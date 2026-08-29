// T-03: Race condition — inventory.reserved arrives before payment.confirmed.
//
// The guard in handleInventoryReserved() checks order.status !== 'paid' and returns
// without action. This test calls service handlers directly in wrong order to verify
// the invariant holds regardless of Kafka consumer lag.
//
// Why unit test (not HTTP): there is no HTTP endpoint to trigger inventory.reserved —
// it comes from Kafka. Direct service calls are the only way to control event order.

import { describe, it, expect, vi, beforeEach } from 'vitest'
import { v4 as uuid } from 'uuid'
import type { Order } from '../../src/types.js'

// Mocked before module load — prevents connections to Kafka, ES, WebSocket
vi.mock('../../src/kafka/producer.js', () => ({
  publishEvent: vi.fn().mockResolvedValue(undefined),
}))
vi.mock('../../src/websocket/server.js', () => ({
  broadcast: vi.fn(),
}))
vi.mock('../../src/elastic/client.js', () => ({
  indexOrder:            vi.fn().mockResolvedValue(undefined),
  getOrderById:          vi.fn().mockResolvedValue(null),
  searchOrdersByStatus:  vi.fn().mockResolvedValue([]),
  forceRefresh:          vi.fn().mockResolvedValue(undefined),
}))
vi.mock('../../src/outbox/store.js', () => ({
  addToOutbox: vi.fn(),
}))

import { handleInventoryReserved, handlePaymentWebhook } from '../../src/services/order.service.js'
import { orders } from '../../src/routes/orders.js'

function makeOrder(overrides: Partial<Order> = {}): Order {
  return {
    id:             uuid(),
    customerId:     'c-test',
    items:          [{ productId: 'p1', quantity: 1, price: 10 }],
    totalAmount:    10,
    status:         'pending',
    idempotencyKey: uuid(),
    createdAt:      new Date().toISOString(),
    updatedAt:      new Date().toISOString(),
    ...overrides,
  }
}

describe('T-03: Race condition — inventory before payment', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it('guard holds: no-op when order is pending @temporal @t03', async () => {
    const order = makeOrder({ status: 'pending' })
    orders.set(order.id, order)

    await handleInventoryReserved(order.id)

    expect(orders.get(order.id)?.status).toBe('pending')
  })

  it('guard holds: no-op when order is payment_pending @temporal @t03', async () => {
    const order = makeOrder({ status: 'payment_pending' })
    orders.set(order.id, order)

    await handleInventoryReserved(order.id)

    expect(orders.get(order.id)?.status).toBe('payment_pending')
  })

  it('status invariant: reserved never precedes paid even under race @temporal @t03', async () => {
    const order = makeOrder({ status: 'pending' })
    orders.set(order.id, order)

    // Simulate the race: inventory.reserved consumer has lower lag than payment.confirmed.
    // In production this happens when consumer groups process at different speeds.
    await handleInventoryReserved(order.id)

    // Guard must hold — status cannot jump to 'reserved' without passing through 'paid'
    expect(orders.get(order.id)?.status).toBe('pending')

    // Payment arrives later (correct order restored)
    await handlePaymentWebhook({
      orderId:        order.id,
      paymentId:      uuid(),
      status:         'success',
      amount:         10,
      timestamp:      new Date().toISOString(),
      idempotencyKey: order.idempotencyKey,
    })

    expect(orders.get(order.id)?.status).toBe('paid')
  })

  it('happy path: proceeds normally when payment arrived first @temporal @t03', async () => {
    const order = makeOrder({ status: 'paid' })
    orders.set(order.id, order)

    await handleInventoryReserved(order.id)

    // paid → reserved → confirmed (via confirmOrder)
    expect(orders.get(order.id)?.status).toBe('confirmed')
  })

  it('failed payment: inventory after failed payment is also a no-op @temporal @t03', async () => {
    const order = makeOrder({ status: 'failed' })
    orders.set(order.id, order)

    await handleInventoryReserved(order.id)

    expect(orders.get(order.id)?.status).toBe('failed')
  })
})
