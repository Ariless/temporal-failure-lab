// Domain types for the e-commerce order processing SUT.
// Every temporal bug in this system involves one of these states transitioning
// in unexpected order or timing.

export type OrderStatus =
  | 'pending'         // just created, waiting for payment
  | 'payment_pending' // payment webhook sent, not confirmed yet
  | 'paid'            // payment confirmed
  | 'reserved'        // inventory reserved
  | 'confirmed'       // order fully confirmed
  | 'shipped'
  | 'cancelled'
  | 'failed'

export interface Order {
  id: string
  customerId: string
  items: OrderItem[]
  totalAmount: number
  status: OrderStatus
  idempotencyKey: string   // prevents duplicate orders on retry
  createdAt: string        // ISO string
  updatedAt: string
}

export interface OrderItem {
  productId: string
  quantity: number
  price: number
}

export interface PaymentWebhookPayload {
  orderId: string
  paymentId: string
  status: 'success' | 'failed'
  amount: number
  timestamp: string
  idempotencyKey: string  // same key as order — prevents double-processing
}

export interface KafkaEvent<T = unknown> {
  eventId: string
  eventType: string
  payload: T
  timestamp: string
  correlationId: string   // trace an order through all events
}

export interface WebSocketMessage {
  type: 'order_status_changed' | 'inventory_reserved' | 'payment_confirmed'
  orderId: string
  status: OrderStatus
  timestamp: string
}
