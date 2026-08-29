import { Router, Request, Response } from 'express'
import { v4 as uuid } from 'uuid'
import { Order, OrderItem } from '../types.js'
import { indexOrder, getOrderById, searchOrdersByStatus } from '../elastic/client.js'
import { addToOutbox } from '../outbox/store.js'
import { config } from '../config/env.js'

export const ordersRouter = Router()

// In-memory store — no database needed for temporal behaviour testing
const orders = new Map<string, Order>()

// POST /orders — create a new order
// Idempotency: same idempotencyKey returns existing order, not a duplicate
ordersRouter.post('/', async (req: Request, res: Response) => {
  const { customerId, items, idempotencyKey } = req.body as {
    customerId: string
    items: OrderItem[]
    idempotencyKey: string
  }

  // Idempotency check — same key = same result, no duplicate order
  const existing = [...orders.values()].find(o => o.idempotencyKey === idempotencyKey)
  if (existing) {
    return res.status(200).json(existing)
  }

  const order: Order = {
    id:             uuid(),
    customerId,
    items,
    totalAmount:    items.reduce((sum, i) => sum + i.price * i.quantity, 0),
    status:         'pending',
    idempotencyKey,
    createdAt:      new Date().toISOString(),
    updatedAt:      new Date().toISOString(),
  }

  orders.set(order.id, order)

  // Index to Elasticsearch — NOT immediately searchable (refresh delay)
  await indexOrder(order)

  // Write to outbox instead of publishing directly to Kafka.
  // The relay will pick this up and publish asynchronously.
  // If relay is paused, the event stays pending — order is created but Kafka is not notified yet.
  addToOutbox(config.topics.orderCreated, 'order.created', order, order.id)

  return res.status(201).json(order)
})

// GET /orders/search?status=pending — searches Elasticsearch
// WARNING: subject to refresh delay — document may not appear immediately
// Must be defined before /:id or Express matches "search" as an id param.
ordersRouter.get('/search', async (req: Request, res: Response) => {
  const status = req.query.status as string
  const results = await searchOrdersByStatus(status)
  return res.json(results)
})

// GET /orders/:id
ordersRouter.get('/:id', (req: Request<{ id: string }>, res: Response) => {
  const order = orders.get(req.params.id)
  if (!order) return res.status(404).json({ error: 'Order not found' })
  return res.json(order)
})

// Internal: update order status (called by Kafka consumers)
export function updateOrderStatus(orderId: string, status: Order['status']): Order | null {
  const order = orders.get(orderId)
  if (!order) return null
  order.status = status
  order.updatedAt = new Date().toISOString()
  indexOrder(order)  // async, intentionally not awaited — testing eventual consistency
  return order
}

export { orders }
