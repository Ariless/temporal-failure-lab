// T-06: Dead Letter Queue — consumer failure captures messages instead of dropping them.
//
// Without DLQ: consumer throws → message silently dropped → order stuck at 'paid' forever,
//   no error visible, system appears healthy.
// With DLQ: consumer throws → message captured in DLQ → inspectable via GET /dlq,
//   replayable via POST /dlq/:id/replay.
//
// The temporal bug: there is no signal that something is wrong.
// A test that polls "wait for confirmed" times out with a misleading timeout error,
// not with "inventory service is down".

import { describe, it, expect, beforeEach } from 'vitest'
import { post, get } from '../helpers/api.js'
import { config } from '../../src/config/env.js'
import { pollUntil, sleep } from '../helpers/poll.js'
import { Order } from '../../src/types.js'
import { DLQEntry } from '../../src/dlq/store.js'
import { v4 as uuid } from 'uuid'

interface DLQResponse {
  counts: { total: number }
  entries: DLQEntry[]
}

async function createOrder(): Promise<Order> {
  return post<Order>('/orders', {
    customerId: 'c-dlq',
    items: [{ productId: 'p1', quantity: 1, price: 20 }],
    idempotencyKey: uuid(),
  })
}

async function payOrder(order: Order): Promise<void> {
  await post('/webhooks/payment', {
    orderId:        order.id,
    paymentId:      uuid(),
    status:         'success',
    amount:         order.totalAmount,
    timestamp:      new Date().toISOString(),
    idempotencyKey: order.idempotencyKey,
  })
}

describe('T-06: Dead Letter Queue', () => {
  beforeEach(async () => {
    // Clear DLQ between tests
    const { entries } = await get<DLQResponse>('/dlq')
    await Promise.all(entries.map(e => post(`/dlq/${e.id}/replay`, {}).catch(() => {})))
  })

  it('failed inventory consumer adds entry to DLQ @temporal @t06', async () => {
    // Arm the failure
    await post('/dlq/test/fail-next-inventory', {})

    const order = await createOrder()
    await payOrder(order)

    // Wait for order to reach 'paid' (webhook processed via HTTP)
    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'paid',
      `order ${order.id} reaches paid`,
      { timeoutMs: config.storeSettleMs }
    )

    // Allow Kafka consumer time to process payment.confirmed → fail → DLQ
    await sleep(1500)

    const dlq = await get<DLQResponse>('/dlq')
    const entry = dlq.entries.find(e =>
      e.topic === 'payment.confirmed' ||
      typeof e.payload === 'object' && (e.payload as Record<string, unknown>)?.orderId === order.id
    )

    expect(dlq.counts.total).toBeGreaterThan(0)
    expect(entry).toBeDefined()
    expect(entry!.error).toContain('Inventory service temporarily unavailable')
  })

  it('order stays at paid — never reaches confirmed when inventory is in DLQ @temporal @t06', async () => {
    await post('/dlq/test/fail-next-inventory', {})

    const order = await createOrder()
    await payOrder(order)

    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'paid',
      `order ${order.id} reaches paid`,
      { timeoutMs: config.storeSettleMs }
    )

    // Wait long enough that confirmed WOULD have arrived if inventory worked
    await sleep(2000)

    const stuck = await get<Order>(`/orders/${order.id}`)

    // T-06: order is stuck — it will never progress without DLQ replay
    expect(stuck.status).toBe('paid')
    expect(stuck.status).not.toBe('confirmed')
  })

  it('DLQ replay recovers the order — status reaches confirmed @temporal @t06', async () => {
    await post('/dlq/test/fail-next-inventory', {})

    const order = await createOrder()
    await payOrder(order)

    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'paid',
      `order reaches paid`,
      { timeoutMs: config.storeSettleMs }
    )

    await sleep(1500)

    // Find DLQ entry for this order
    const dlq = await get<DLQResponse>('/dlq')
    const entry = dlq.entries.find(e => {
      const p = e.payload as Record<string, unknown>
      return p?.orderId === order.id
    })
    expect(entry).toBeDefined()

    // Replay — inventory reservation runs again (without fail flag this time)
    const result = await post<{ replayed: boolean }>(`/dlq/${entry!.id}/replay`, {})
    expect(result.replayed).toBe(true)

    // After replay, inventory.reserved is published → order should reach confirmed
    await pollUntil(
      async () => {
        const o = await get<Order>(`/orders/${order.id}`)
        return o.status === 'confirmed' || o.status === 'reserved'
      },
      `order reaches confirmed after DLQ replay`,
      { timeoutMs: config.storeSettleMs }
    )

    // Entry removed from DLQ after successful replay
    const afterReplay = await get<DLQResponse>('/dlq')
    const stillInDLQ = afterReplay.entries.find(e => e.id === entry!.id)
    expect(stillInDLQ).toBeUndefined()
  })

  it('successful flow has no DLQ entries @temporal @t06', async () => {
    // No fail flag set — inventory works normally
    const order = await createOrder()
    await payOrder(order)

    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'paid',
      `order reaches paid`,
      { timeoutMs: config.storeSettleMs }
    )

    await sleep(1500)

    const dlq = await get<DLQResponse>('/dlq')
    const forThisOrder = dlq.entries.filter(e => {
      const p = e.payload as Record<string, unknown>
      return p?.orderId === order.id
    })
    expect(forThisOrder).toHaveLength(0)
  })
})
