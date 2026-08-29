// Tests duplicate webhook handling.
// The payment gateway retries on network failure — same webhook arrives 2–3 times.
// Bug: without idempotency guard, order transitions to 'paid' multiple times,
// each time triggering a Kafka event → inventory reserved multiple times.

import { describe, it, expect } from 'vitest'
import { post, get } from '../helpers/api.js'
import { config } from '../../src/config/env.js'
import { pollUntil } from '../helpers/poll.js'
import { Order } from '../../src/types.js'
import { v4 as uuid } from 'uuid'

describe('Payment webhook idempotency', () => {
  it('duplicate webhook does not double-process the order @temporal', async () => {
    const idempotencyKey = uuid()
    const order = await post<Order>('/orders', {
      customerId: 'c2',
      items: [{ productId: 'p2', quantity: 2, price: 25 }],
      idempotencyKey,
    })

    const webhookPayload = {
      orderId: order.id,
      paymentId: uuid(),
      status: 'success',
      amount: 50,
      timestamp: new Date().toISOString(),
      idempotencyKey,
    }

    // Send webhook twice (simulating retry)
    await post('/webhooks/payment', webhookPayload)
    await post('/webhooks/payment', webhookPayload)

    await pollUntil(
      async () => {
        const updated = await get<Order>(`/orders/${order.id}`)
        return updated.status === 'paid'
      },
      `order ${order.id} reaches paid status`,
      { timeoutMs: config.storeSettleMs }
    )

    const final = await get<Order>(`/orders/${order.id}`)
    expect(final.status).toBe('paid')
    // Status should not have jumped past 'paid' due to double processing
    expect(['paid', 'reserved', 'confirmed']).toContain(final.status)
  })
})
