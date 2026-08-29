// T-04: Fire-and-forget ES update.
//
// updateOrderStatus() calls indexOrder() without await. After a status transition,
// the in-memory store reflects the new status immediately, but ES search may still
// return the old status — the write is in-flight, not complete.
//
// This is different from T-01 (initial indexing delay):
//   T-01 — the ES write has started but the document isn't searchable yet
//   T-04 — the ES write may not have even started by the time we check

import { describe, it, expect } from 'vitest'
import { post, get } from '../helpers/api.js'
import { pollUntil } from '../helpers/poll.js'
import { config } from '../../src/config/env.js'
import type { Order } from '../../src/types.js'
import { v4 as uuid } from 'uuid'

async function createOrder(): Promise<Order> {
  return post<Order>('/orders', {
    customerId:     'c-t04',
    items:          [{ productId: 'p1', quantity: 1, price: 30 }],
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

describe('T-04: Fire-and-forget ES update after status change', () => {
  it('direct lookup shows updated status before ES search does @temporal @t04', async () => {
    const order = await createOrder()
    await payOrder(order)

    // Poll in-memory until 'paid' — this confirms the status changed in memory.
    // GET /orders/:id reads in-memory, not ES — always immediate.
    const tPaid = Date.now()
    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'paid',
      `order ${order.id} paid in memory`,
      { timeoutMs: 5000 }
    )
    const memoryMs = Date.now() - tPaid

    // Immediately after — ES may not have the updated status yet.
    // updateOrderStatus() fired indexOrder() without await; the write is in-flight.
    const immediateSearch = await get<Order[]>(`/orders/search?status=paid`)
    const inEsImmediately = immediateSearch.some(o => o.id === order.id)

    // Eventually ES must catch up — poll until the updated status is searchable.
    await pollUntil(
      async () => {
        const results = await get<Order[]>(`/orders/search?status=paid`)
        return results.some(o => o.id === order.id)
      },
      `order ${order.id} searchable in ES with status=paid`,
      { timeoutMs: config.elasticsearch.refreshDelay * 5 }
    )
    const esMs = Date.now() - tPaid

    console.log([
      `T-04 timing:`,
      `  memory updated: ${memoryMs}ms`,
      `  ES searchable:  ${esMs}ms`,
      `  gap:            +${esMs - memoryMs}ms`,
      `  in ES immediately: ${inEsImmediately}`,
    ].join('\n'))
  })

  it('ES search shows stale status immediately after status change @temporal @t04', async () => {
    const order = await createOrder()
    await payOrder(order)

    // Wait for in-memory to confirm 'paid'
    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'paid',
      `order ${order.id} paid in memory`,
      { timeoutMs: 5000 }
    )

    // At this point, ES may still have the old status ('pending').
    // A naive test would assert here and flake on every fast run.
    const staleResults = await get<Order[]>(`/orders/search?status=pending`)
    const stillPendingInEs = staleResults.some(o => o.id === order.id)

    if (stillPendingInEs) {
      console.log(`T-04 stale read confirmed: ES shows 'pending' after in-memory updated to 'paid'`)
    }

    // Correct assertion: poll until stale status clears from ES
    await pollUntil(
      async () => {
        const results = await get<Order[]>(`/orders/search?status=pending`)
        return !results.some(o => o.id === order.id)
      },
      `order ${order.id} no longer in ES as pending`,
      { timeoutMs: config.elasticsearch.refreshDelay * 5 }
    )

    // And confirm it now appears under the new status
    await pollUntil(
      async () => {
        const results = await get<Order[]>(`/orders/search?status=paid`)
        return results.some(o => o.id === order.id)
      },
      `order ${order.id} appears in ES as paid`,
      { timeoutMs: config.elasticsearch.refreshDelay * 3 }
    )
  })

  it('multiple status transitions each introduce a fresh lag @temporal @t04', async () => {
    const order = await createOrder()
    await payOrder(order)

    // Wait for 'paid' in memory and ES
    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'paid',
      'paid in memory',
      { timeoutMs: 5000 }
    )
    await pollUntil(
      async () => {
        const r = await get<Order[]>(`/orders/search?status=paid`)
        return r.some(o => o.id === order.id)
      },
      'paid in ES',
      { timeoutMs: config.elasticsearch.refreshDelay * 5 }
    )

    // Each subsequent status change (e.g. reserved, confirmed via Kafka consumer)
    // also calls updateOrderStatus → fire-and-forget indexOrder.
    // This test confirms that after 'confirmed', ES search eventually reflects it.
    await pollUntil(
      async () => {
        const order_ = await get<Order>(`/orders/${order.id}`)
        return order_.status === 'confirmed'
      },
      'confirmed in memory',
      { timeoutMs: 8000 }
    )

    await pollUntil(
      async () => {
        const r = await get<Order[]>(`/orders/search?status=confirmed`)
        return r.some(o => o.id === order.id)
      },
      'confirmed in ES',
      { timeoutMs: config.elasticsearch.refreshDelay * 5 }
    )
  })
})
