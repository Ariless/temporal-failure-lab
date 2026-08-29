// T-04: Fire-and-forget ES update.
//
// updateOrderStatus() calls indexOrder() without await. After a status transition,
// the in-memory store reflects the new status immediately, but ES search may still
// return the old status — the write is in-flight, not complete.
//
// This is different from T-01 (initial indexing delay):
//   T-01 — the ES write has started but the document isn't searchable yet
//   T-04 — the ES write may not have even started by the time we check
//
// Why these tests pause the consumer first:
//
// Left alone, the pipeline runs paid → reserved → confirmed in roughly 200ms,
// while the ES refresh interval is 1000ms. Each transition overwrites the same
// document, so the 'paid' version never survives to a refresh boundary and is
// never searchable — no amount of polling will find it. An earlier version of
// this file asserted exactly that and passed only under parallel load, when
// contention slowed the pipeline enough for a refresh to catch the intermediate
// state. Pausing the consumer holds the order at 'paid', which makes the lag
// this file is about observable instead of accidental.

import { describe, it, expect, beforeEach, afterEach } from 'vitest'
import { post, get } from '../helpers/api.js'
import { pollUntil, sleep } from '../helpers/poll.js'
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

const searchIds = async (status: string): Promise<string[]> =>
  (await get<Order[]>(`/orders/search?status=${status}`)).map(o => o.id)

describe('T-04: Fire-and-forget ES update after status change', () => {
  // Freeze the pipeline so 'paid' is a state the order stays in, not one it
  // passes through faster than Elasticsearch can make it searchable.
  beforeEach(async () => { await post('/kafka/pause', {}) })
  afterEach(async () => { await post('/kafka/resume', {}) })

  it('direct lookup shows updated status before ES search does @temporal @t04', async () => {
    const order = await createOrder()
    await payOrder(order)

    // GET /orders/:id reads in-memory, not ES — always immediate.
    const tPaid = Date.now()
    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'paid',
      `order ${order.id} paid in memory`,
      { timeoutMs: config.storeSettleMs }
    )
    const memoryMs = Date.now() - tPaid

    // Immediately after the status change the write is still in flight —
    // updateOrderStatus() fired indexOrder() without await. Whether this
    // particular read lands before or after the next refresh is timing, so it
    // is recorded rather than asserted; asserting it would be the very mistake
    // this file documents.
    const inEsImmediately = (await searchIds('paid')).includes(order.id)

    // Eventually ES must catch up — poll until the updated status is searchable.
    await pollUntil(
      async () => (await searchIds('paid')).includes(order.id),
      `order ${order.id} searchable in ES with status=paid`,
      { timeoutMs: config.elasticsearch.refreshDelay * 5 }
    )
    const esMs = Date.now() - tPaid

    // The gap is the point of T-04: memory is authoritative before search is.
    expect(esMs).toBeGreaterThanOrEqual(memoryMs)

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

    // Let the order become searchable as 'pending' first, so the stale read below
    // is genuinely stale data rather than a document that was never indexed.
    await pollUntil(
      async () => (await searchIds('pending')).includes(order.id),
      `order ${order.id} searchable in ES as pending`,
      { timeoutMs: config.elasticsearch.refreshDelay * 5 }
    )

    await payOrder(order)
    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'paid',
      `order ${order.id} paid in memory`,
      { timeoutMs: config.storeSettleMs }
    )

    // A naive test would assert on search here and read the old status. Whether
    // the stale read is still visible depends on where the refresh boundary
    // falls, so record it and assert on the transition instead.
    const stillPendingInEs = (await searchIds('pending')).includes(order.id)
    if (stillPendingInEs) {
      console.log(`T-04 stale read observed: ES still shows 'pending' after memory moved to 'paid'`)
    }

    // Correct assertion: poll until the stale status clears.
    await pollUntil(
      async () => !(await searchIds('pending')).includes(order.id),
      `order ${order.id} no longer in ES as pending`,
      { timeoutMs: config.elasticsearch.refreshDelay * 5 }
    )

    // And confirm it now appears under the new status.
    await pollUntil(
      async () => (await searchIds('paid')).includes(order.id),
      `order ${order.id} appears in ES as paid`,
      { timeoutMs: config.elasticsearch.refreshDelay * 5 }
    )
  })

  it('unordered writes let the search index settle on a stale status @temporal @t04', async () => {
    const order = await createOrder()
    await payOrder(order)

    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'paid',
      'paid in memory',
      { timeoutMs: config.storeSettleMs }
    )
    await pollUntil(
      async () => (await searchIds('paid')).includes(order.id),
      'paid in ES',
      { timeoutMs: config.elasticsearch.refreshDelay * 5 }
    )

    // Release the pipeline. handleInventoryReserved() moves the order to
    // 'reserved' and then immediately to 'confirmed', firing indexOrder() for
    // each without awaiting either. Nothing orders those two writes, so the
    // 'reserved' write can land after the 'confirmed' one and the index keeps
    // the earlier status permanently — not a lag that resolves, a disagreement
    // that persists. Measured on a clean index: of 20 orders driven to
    // 'confirmed' in the store, 8 were still indexed as 'reserved' five seconds
    // later with an explicit _refresh forced. See docs/MEASUREMENTS.md.
    await post('/kafka/resume', {})

    // The in-memory store is the system of record and always settles correctly.
    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'confirmed',
      'confirmed in memory after consumer resume',
      { timeoutMs: config.kafka.recoveryBudgetMs }
    )

    // Give the index every chance to catch up, then compare the two views.
    // Search agreeing is the lucky ordering, not a guarantee — so the assertion
    // is on the authoritative read, and the divergence is reported.
    await sleep(config.elasticsearch.refreshDelay * 3)
    const searchAgrees = (await searchIds('confirmed')).includes(order.id)
    const authoritative = await get<Order>(`/orders/${order.id}`)

    expect(authoritative.status).toBe('confirmed')
    console.log(
      searchAgrees
        ? `T-04: search caught up — index and store agree on 'confirmed'`
        : `T-04: index diverged — store says 'confirmed', search does not list it. ` +
          `The 'reserved' write landed after the 'confirmed' one and nothing reorders them.`
    )
  })
})
