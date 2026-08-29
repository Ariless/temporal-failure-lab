import { config } from '../config/env.js'
import { Order, PaymentWebhookPayload } from '../types.js'
import { publishEvent } from '../kafka/producer.js'
import { broadcast } from '../websocket/server.js'
import { orders, updateOrderStatus } from '../routes/orders.js'
import { challengeFaults } from '../challenge/faults.js'

// Processes a payment webhook.
// Temporal concern: the same webhook may arrive multiple times (retry) or out-of-order.
export async function handlePaymentWebhook(payload: PaymentWebhookPayload): Promise<void> {
  const order = orders.get(payload.orderId)
  if (!order) return

  // Idempotency: ignore duplicate webhook
  // T-02 challenge fault: guard disabled — duplicate webhook processes twice
  if (!challengeFaults.skipIdempotencyCheck) {
    if (order.status === 'paid' || order.status === 'confirmed') return
  }

  if (payload.status === 'success') {
    updateOrderStatus(payload.orderId, 'paid')
    await publishEvent(config.topics.paymentConfirmed, payload, 'payment.confirmed', payload.orderId)
    broadcast({ type: 'payment_confirmed', orderId: payload.orderId, status: 'paid', timestamp: new Date().toISOString() })
  } else {
    updateOrderStatus(payload.orderId, 'failed')
    await publishEvent(config.topics.dlq, payload, 'payment.failed', payload.orderId)
  }
}

// Processes an inventory reservation result.
// Temporal concern: reservation may arrive before payment confirmation.
export async function handleInventoryReserved(orderId: string): Promise<void> {
  const order = orders.get(orderId)
  if (!order) return

  // T-03 challenge fault: guard disabled — inventory can arrive before payment
  if (!challengeFaults.skipRaceConditionGuard) {
    if (order.status !== 'paid') return
  }

  updateOrderStatus(orderId, 'reserved')
  broadcast({ type: 'inventory_reserved', orderId, status: 'reserved', timestamp: new Date().toISOString() })

  // Confirm after both payment + inventory resolved
  await confirmOrder(orderId)
}

async function confirmOrder(orderId: string): Promise<void> {
  const updated = updateOrderStatus(orderId, 'confirmed')
  if (!updated) return
  await publishEvent(config.topics.statusChanged, updated, 'order.confirmed', orderId)
  broadcast({ type: 'order_status_changed', orderId, status: 'confirmed', timestamp: new Date().toISOString() })
}
