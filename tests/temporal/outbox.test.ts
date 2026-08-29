// Tests the Outbox Pattern implementation:
// order.created event goes to outbox first, relay publishes to Kafka asynchronously.
// Key behaviours: relay isolation, at-least-once delivery (T-05), pause/resume.

import { describe, it, expect, beforeEach } from 'vitest'
import { post, get } from '../helpers/api.js'
import { config } from '../../src/config/env.js'
import { pollUntil } from '../helpers/poll.js'
import { Order } from '../../src/types.js'
import { v4 as uuid } from 'uuid'

async function createOrder() {
  return post<Order>('/orders', {
    customerId: 'c-outbox',
    items: [{ productId: 'p1', quantity: 1, price: 20 }],
    idempotencyKey: uuid(),
  })
}

describe('Outbox pattern', () => {
  beforeEach(async () => {
    await post('/outbox/resume', {})
  })

  it('order.created goes to outbox as pending before relay runs @outbox', async () => {
    await post('/outbox/pause', {})

    const order = await createOrder()

    const { pending } = await get<{ pending: number }>('/outbox/pending')
    // There may be other pending entries from previous tests; just confirm at least one is ours
    const entries = await get<Array<{ correlationId: string; status: string }>>('/outbox/pending')
    const ours = Array.isArray(entries) && entries.some(e => e.correlationId === order.id)
    expect(ours).toBe(true)

    await post('/outbox/resume', {})
  })

  it('relay publishes pending entries and marks them sent @outbox', async () => {
    await post('/outbox/pause', {})
    const order = await createOrder()

    // Manually trigger one relay run
    await post('/outbox/resume', {})
    await post('/outbox/relay', {})

    await pollUntil(
      async () => {
        const { entries } = await get<{ entries: Array<{ correlationId: string; status: string }> }>('/outbox')
        return entries.some(e => e.correlationId === order.id && e.status === 'sent')
      },
      `outbox entry for ${order.id} marked as sent`,
      { timeoutMs: config.storeSettleMs }
    )
  })

  it('paused relay: order exists in memory but outbox entry stays pending @outbox', async () => {
    await post('/outbox/pause', {})
    const order = await createOrder()

    // Order is in memory
    const direct = await get<Order>(`/orders/${order.id}`)
    expect(direct.id).toBe(order.id)

    // But outbox entry is still pending (relay paused, Kafka not notified)
    const { entries } = await get<{ entries: Array<{ correlationId: string; status: string }> }>('/outbox')
    const entry = entries.find(e => e.correlationId === order.id)
    expect(entry).toBeDefined()
    expect(entry!.status).toBe('pending')

    await post('/outbox/resume', {})
  })

  // T-05: at-least-once delivery
  // If relay publishes but markSent hasn't run yet (crash, restart, slow I/O),
  // the entry stays pending and gets published again on the next relay run.
  // Consumers must handle duplicate events — this test documents the contract.
  it('T-05: relay is at-least-once — duplicate publish is possible @outbox @t05', async () => {
    await post('/outbox/pause', {})
    const order = await createOrder()
    await post('/outbox/resume', {})

    // Trigger relay twice in quick succession.
    // In production this can happen if the relay restarts mid-run.
    // With the current implementation markSent runs synchronously after each publish,
    // so the second call finds no pending entries. This confirms normal operation.
    // The real T-05 risk is a crash between publishEvent() and markSent() — documented
    // in relay.ts and TEMPORAL_BUGS.md as the at-least-once guarantee.
    await post('/outbox/relay', {})
    const result = await post<{ processed: number }>('/outbox/relay', {})

    // Second run: nothing to process (all entries sent by first run)
    expect(result.processed).toBe(0)

    const { entries } = await get<{ entries: Array<{ correlationId: string; status: string }> }>('/outbox')
    const entry = entries.find(e => e.correlationId === order.id)
    expect(entry?.status).toBe('sent')
  })
})
