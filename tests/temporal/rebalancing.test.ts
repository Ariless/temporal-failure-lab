// T-07: Consumer group rebalancing window.
//
// During a Kafka rebalance, the consumer stops processing for the entire group.
// In production this takes 5–30 seconds (session.timeout.ms negotiation).
// Here we simulate it via POST /kafka/pause and /kafka/resume.
//
// The temporal bug: orders created during the rebalancing window appear stuck.
// GET /orders/:id returns 200, API is healthy — but the pipeline is frozen.
// The system gives no signal. A test that polls "wait for confirmed" will time out
// with no indication that the consumer was paused.

import { describe, it, expect, afterEach } from 'vitest'
import { post, get } from '../helpers/api.js'
import { pollUntil, pollFor, sleep } from '../helpers/poll.js'
import { config } from '../../src/config/env.js'
import type { Order } from '../../src/types.js'
import { v4 as uuid } from 'uuid'

async function createOrder(): Promise<Order> {
  return post<Order>('/orders', {
    customerId:     'c-rebalance',
    items:          [{ productId: 'p1', quantity: 1, price: 25 }],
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

describe('T-07: Consumer group rebalancing window', () => {
  afterEach(async () => {
    // Always resume consumer so other tests are not affected
    await post('/kafka/resume', {})
  })

  it('consumer reports paused status during rebalancing window @temporal @t07', async () => {
    const before = await get<{ consumer: { paused: boolean } }>('/kafka/status')
    expect(before.consumer.paused).toBe(false)

    await post('/kafka/pause', {})

    const during = await get<{ consumer: { paused: boolean; status: string } }>('/kafka/status')
    expect(during.consumer.paused).toBe(true)
    expect(during.consumer.status).toBe('rebalancing')

    await post('/kafka/resume', {})

    const after = await get<{ consumer: { paused: boolean } }>('/kafka/status')
    expect(after.consumer.paused).toBe(false)
  })

  it('order paid during rebalancing stays at paid — pipeline frozen @temporal @t07', async () => {
    // Simulate rebalancing window
    await post('/kafka/pause', {})

    const order = await createOrder()
    await payOrder(order)

    // HTTP webhook path is unaffected — order reaches 'paid' immediately
    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'paid',
      `order ${order.id} reaches paid via HTTP`,
      { timeoutMs: config.storeSettleMs }
    )

    // Consumer paused → inventory.reserved never published → order stays at 'paid'
    await sleep(1500)

    const stuck = await get<Order>(`/orders/${order.id}`)
    expect(stuck.status).toBe('paid')      // frozen
    expect(stuck.status).not.toBe('confirmed')
    expect(stuck.status).not.toBe('reserved')
  })

  it('after rebalancing completes, pipeline recovers automatically @temporal @t07', async () => {
    await post('/kafka/pause', {})

    const order = await createOrder()
    await payOrder(order)

    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'paid',
      `order ${order.id} reaches paid`,
      { timeoutMs: config.storeSettleMs }
    )

    // Verify stuck before resume
    await sleep(800)
    const stuck = await get<Order>(`/orders/${order.id}`)
    expect(stuck.status).toBe('paid')

    // Simulate rebalancing complete — consumer resumes, processes backlog
    await post('/kafka/resume', {})

    // Pipeline recovers: payment.confirmed is re-consumed → inventory.reserved published
    await pollUntil(
      async () => {
        const o = await get<Order>(`/orders/${order.id}`)
        return o.status === 'confirmed' || o.status === 'reserved'
      },
      `order ${order.id} reaches confirmed after rebalancing`,
      { timeoutMs: config.elasticsearch.refreshDelay * 10 }
    )
  })

  it('multiple orders queued during rebalancing are all eventually processed @temporal @t07', async () => {
    await post('/kafka/pause', {})

    // Create 3 orders and pay them during the rebalancing window
    const orders = await Promise.all([
      createOrder().then(o => payOrder(o).then(() => o)),
      createOrder().then(o => payOrder(o).then(() => o)),
      createOrder().then(o => payOrder(o).then(() => o)),
    ])

    // All reach 'paid' via HTTP (unaffected by consumer pause)
    await Promise.all(orders.map(order =>
      pollUntil(
        async () => (await get<Order>(`/orders/${order.id}`)).status === 'paid',
        `order ${order.id} reaches paid`,
        { timeoutMs: config.storeSettleMs }
      )
    ))

    // All stuck before resume
    await sleep(800)
    for (const order of orders) {
      const o = await get<Order>(`/orders/${order.id}`)
      expect(o.status).toBe('paid')
    }

    // Resume — consumer processes all queued messages
    await post('/kafka/resume', {})

    // All orders eventually reach confirmed
    await Promise.all(orders.map(order =>
      pollUntil(
        async () => {
          const o = await get<Order>(`/orders/${order.id}`)
          return o.status === 'confirmed' || o.status === 'reserved'
        },
        `order ${order.id} recovers after rebalancing`,
        { timeoutMs: config.elasticsearch.refreshDelay * 15 }
      )
    ))
  })

  it('consumer lag names the backlog that a status poll can only infer @temporal @t07', async () => {
    type Lag = { paused: boolean; totalLag: number; topics: { topic: string; lag: number }[] }

    await post('/kafka/resume', {})
    await pollUntil(
      async () => (await get<Lag>('/kafka/lag')).totalLag === 0,
      'lag drains before the test starts',
      { timeoutMs: config.kafka.recoveryBudgetMs }
    )

    await post('/kafka/pause', {})

    const order = await createOrder()
    await payOrder(order)

    // While the consumer is paused the API stays healthy and the order simply
    // stops moving. Without lag, a test can only wait for a status that will
    // never arrive and call the timeout a failure. With it, the backlog is a
    // number that can be asserted while it is happening.
    const during = await pollFor<Lag>(
      async () => {
        const lag = await get<Lag>('/kafka/lag')
        return lag.totalLag > 0 ? lag : null
      },
      'lag reports the paused backlog',
      { timeoutMs: config.storeSettleMs }
    )

    expect(during.paused).toBe(true)
    expect(during.totalLag).toBeGreaterThan(0)

    const stuck = await get<Order>(`/orders/${order.id}`)
    expect(stuck.status).toBe('paid')

    await post('/kafka/resume', {})

    await pollUntil(
      async () => (await get<Lag>('/kafka/lag')).totalLag === 0,
      'lag drains after the rebalancing window closes',
      { timeoutMs: config.kafka.recoveryBudgetMs }
    )
    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'confirmed',
      'order completes once the consumer catches up',
      { timeoutMs: config.kafka.recoveryBudgetMs }
    )
  })
})
