// WebSocket delivery — the fourth observer of order state.
//
// Three views of an order have their own tests already: the in-memory store
// (authoritative, immediate), the Elasticsearch index (lagging, and sometimes
// permanently wrong — T-04), and the Kafka consumer (can be frozen — T-07).
// The fourth is the WebSocket broadcast, and it has a property the others do
// not: it has no history. broadcast() writes to whoever is connected at that
// instant and keeps no log, so a subscriber that arrives late has no way to
// learn what it missed — and no way to know that it missed anything.
//
// These tests assert delivery and ordering for a live subscriber, and pin the
// absence of replay as a deliberate property rather than an oversight.

import { describe, it, expect } from 'vitest'
import { WebSocket } from 'ws'
import { post, get } from '../helpers/api.js'
import { pollUntil, sleep } from '../helpers/poll.js'
import { config } from '../../src/config/env.js'
import type { Order, WebSocketMessage } from '../../src/types.js'
import { v4 as uuid } from 'uuid'

const WS_URL = `ws://localhost:${config.port + 1}`

// Collects broadcasts until closed. Messages for other tests' orders arrive on
// the same socket, so callers filter by orderId.
async function subscribe(): Promise<{ messages: WebSocketMessage[]; close: () => void }> {
  const ws = new WebSocket(WS_URL)
  const messages: WebSocketMessage[] = []
  ws.on('message', raw => messages.push(JSON.parse(raw.toString()) as WebSocketMessage))
  await new Promise<void>((resolve, reject) => {
    ws.on('open', () => resolve())
    ws.on('error', reject)
  })
  return { messages, close: () => ws.close() }
}

async function createOrder(): Promise<Order> {
  return post<Order>('/orders', {
    customerId:     'c-ws',
    items:          [{ productId: 'p1', quantity: 1, price: 15 }],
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

const forOrder = (messages: WebSocketMessage[], id: string): WebSocketMessage[] =>
  messages.filter(m => m.orderId === id)

describe('WebSocket delivery — the observer with no history', () => {
  it('every status transition reaches a live subscriber, in pipeline order @temporal @ws', async () => {
    const sub = await subscribe()
    try {
      const order = await createOrder()
      await payOrder(order)

      await pollUntil(
        async () => (await get<Order>(`/orders/${order.id}`)).status === 'confirmed',
        'order reaches confirmed in the store',
        { timeoutMs: config.kafka.recoveryBudgetMs }
      )

      // The store settling and the broadcast arriving are two different events.
      await pollUntil(
        async () => forOrder(sub.messages, order.id).length >= 3,
        'all three broadcasts delivered',
        { timeoutMs: config.storeSettleMs }
      )

      const received = forOrder(sub.messages, order.id)
      expect(received.map(m => m.type)).toEqual([
        'payment_confirmed',
        'inventory_reserved',
        'order_status_changed',
      ])
      expect(received.map(m => m.status)).toEqual(['paid', 'reserved', 'confirmed'])

      // Ordering is not merely the arrival order — the timestamps must agree.
      const times = received.map(m => Date.parse(m.timestamp))
      expect(times[1]).toBeGreaterThanOrEqual(times[0])
      expect(times[2]).toBeGreaterThanOrEqual(times[1])
    } finally {
      sub.close()
    }
  })

  it('no transition is delivered twice @temporal @ws', async () => {
    const sub = await subscribe()
    try {
      const order = await createOrder()
      await payOrder(order)

      await pollUntil(
        async () => (await get<Order>(`/orders/${order.id}`)).status === 'confirmed',
        'order reaches confirmed in the store',
        { timeoutMs: config.kafka.recoveryBudgetMs }
      )
      await sleep(config.elasticsearch.refreshDelay)

      // At-least-once applies to the Kafka path (T-05), but a duplicate that
      // reaches the socket would show the user the same transition twice.
      const types = forOrder(sub.messages, order.id).map(m => m.type)
      expect(types).toHaveLength(new Set(types).size)
    } finally {
      sub.close()
    }
  })

  it('a subscriber that connects late cannot recover what it missed @temporal @ws', async () => {
    const order = await createOrder()
    await payOrder(order)

    await pollUntil(
      async () => (await get<Order>(`/orders/${order.id}`)).status === 'confirmed',
      'order reaches confirmed before anyone is listening',
      { timeoutMs: config.kafka.recoveryBudgetMs }
    )

    // Only now does the observer arrive.
    const sub = await subscribe()
    try {
      await sleep(config.elasticsearch.refreshDelay)

      // Nothing is replayed. The socket carries no history, so the late
      // subscriber sees an empty stream and cannot distinguish "this order had
      // no transitions" from "I was not here for them". Anything that needs to
      // know the current state has to ask the store — which is exactly why the
      // dashboard reads GET /orders/:id rather than trusting the event feed.
      expect(forOrder(sub.messages, order.id)).toHaveLength(0)

      const authoritative = await get<Order>(`/orders/${order.id}`)
      expect(authoritative.status).toBe('confirmed')
    } finally {
      sub.close()
    }
  })
})
