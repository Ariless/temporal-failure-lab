// Index divergence — how often the search index ends up disagreeing with the
// system of record, measured rather than assumed.
//
// T-04 is usually described as "the index lags". It does, and separately it can
// settle on the wrong answer and stay there. handleInventoryReserved() sets
// 'reserved' and then immediately 'confirmed', firing an un-awaited
// indexOrder() for each. Nothing orders those two writes. When the 'reserved'
// write lands second, the document keeps the earlier status permanently —
// there is no later write coming, so no amount of waiting resolves it.
//
// This file drives a batch of orders to completion, forces a refresh, and
// compares the two views. It asserts the invariants that must hold whatever the
// ordering happens to be, and reports the divergence rate as a measurement.
// If someone ever adds the missing await, the rate drops to zero and the log
// says so — the test stays green, because a fixed system is not a failure.

import { describe, it, expect } from 'vitest'
import { post, get } from '../helpers/api.js'
import { pollUntil } from '../helpers/poll.js'
import { config } from '../../src/config/env.js'
import type { Order, OrderStatus } from '../../src/types.js'
import { v4 as uuid } from 'uuid'

const BATCH = 12

// Statuses an order legitimately passes through on the way to 'confirmed'.
// The index may hold any of these; anything else would be corruption, not
// reordering.
const PASSED_THROUGH: OrderStatus[] = ['paid', 'reserved', 'confirmed']

async function createAndPay(): Promise<Order> {
  const order = await post<Order>('/orders', {
    customerId:     'c-divergence',
    items:          [{ productId: 'p1', quantity: 1, price: 10 }],
    idempotencyKey: uuid(),
  })
  await post('/webhooks/payment', {
    orderId:        order.id,
    paymentId:      uuid(),
    status:         'success',
    amount:         order.totalAmount,
    timestamp:      new Date().toISOString(),
    idempotencyKey: order.idempotencyKey,
  })
  return order
}

// Ask Elasticsearch directly. Going through the SUT's search endpoint would
// measure the refresh boundary as well; here the question is only what the
// document holds once every write has had its chance to land.
async function indexedStatus(id: string): Promise<OrderStatus | null> {
  const res = await fetch(`${config.elasticsearch.node}/orders/_doc/${id}`)
  if (!res.ok) return null
  const body = await res.json() as { _source?: { status?: OrderStatus } }
  return body._source?.status ?? null
}

async function forceRefresh(): Promise<void> {
  await fetch(`${config.elasticsearch.node}/orders/_refresh`, { method: 'POST' })
}

describe('Index divergence under unordered writes @temporal @t04', () => {
  it('measures how often the index disagrees with the system of record', async () => {
    const orders: Order[] = []
    for (let i = 0; i < BATCH; i++) orders.push(await createAndPay())

    // Every order must reach 'confirmed' in the store. This is the invariant —
    // the system of record is never allowed to be wrong.
    for (const order of orders) {
      await pollUntil(
        async () => (await get<Order>(`/orders/${order.id}`)).status === 'confirmed',
        `order ${order.id} confirmed in the store`,
        { timeoutMs: config.kafka.recoveryBudgetMs }
      )
    }

    // Give every in-flight index write time to land, then publish them all.
    // After this point nothing further is coming: what the index holds now is
    // what it will hold forever.
    await new Promise(r => setTimeout(r, config.elasticsearch.refreshDelay * 3))
    await forceRefresh()

    const indexed = await Promise.all(orders.map(o => indexedStatus(o.id)))

    const missing  = indexed.filter(s => s === null).length
    const agreeing = indexed.filter(s => s === 'confirmed').length
    const stale    = indexed.filter(s => s !== null && s !== 'confirmed').length

    // Invariant 1: the pipeline indexes every order it processes.
    expect(missing).toBe(0)

    // Invariant 2: a stale document holds a status the order genuinely passed
    // through. Reordering can lose the latest write; it cannot invent a status.
    for (const status of indexed) {
      expect(PASSED_THROUGH).toContain(status)
    }

    // Invariant 3: the store is authoritative and unaffected by any of this.
    for (const order of orders) {
      const authoritative = await get<Order>(`/orders/${order.id}`)
      expect(authoritative.status).toBe('confirmed')
    }

    const rate = Math.round((stale / BATCH) * 100)
    console.log([
      `Index divergence over ${BATCH} completed orders:`,
      `  index agrees ('confirmed'):  ${agreeing}`,
      `  index stale (earlier status): ${stale}  → ${rate}%`,
      `  missing from index:           ${missing}`,
      stale === 0
        ? `  no divergence this run — either lucky ordering, or indexOrder() is awaited now`
        : `  ${stale} of ${BATCH} orders will show the wrong status to any search-based view, permanently`,
    ].join('\n'))
  })
})
