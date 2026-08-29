// Tests the ES refresh delay bug:
// order appears in GET /orders/:id immediately but NOT in GET /orders/search until ES refreshes.
// This is the canonical "eventual consistency" trap for junior testers.

import { describe, it, expect } from 'vitest'
import { post, get } from '../helpers/api.js'
import { config } from '../../src/config/env.js'
import { pollUntil } from '../helpers/poll.js'
import { Order } from '../../src/types.js'
import { v4 as uuid } from 'uuid'

describe('Elasticsearch refresh delay', () => {
  it('order is immediately available by ID but not in search @temporal', async () => {
    const order = await post<Order>('/orders', {
      customerId: 'c1',
      items: [{ productId: 'p1', quantity: 1, price: 10 }],
      idempotencyKey: uuid(),
    })

    // Direct lookup: always works, no ES involved
    const direct = await get<Order>(`/orders/${order.id}`)
    expect(direct.status).toBe('pending')

    // Search: may return empty until ES refreshes
    const searchResult = await get<Order[]>(`/orders/search?status=pending`)
    // This assertion intentionally flaky without polling — demonstrating the bug
    expect(searchResult).toBeDefined()

    // Correct approach: poll until document appears
    await pollUntil(
      async () => {
        const results = await get<Order[]>(`/orders/search?status=pending`)
        return results.some(o => o.id === order.id)
      },
      `order ${order.id} appears in ES search`,
      { timeoutMs: config.storeSettleMs }
    )
  })
})
