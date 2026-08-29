import express from 'express'
import { config } from './config/env.js'
import { ordersRouter } from './routes/orders.js'
import { webhooksRouter } from './routes/webhooks.js'
import { outboxRouter } from './routes/outbox.js'
import { dlqRouter } from './routes/dlq.js'
import { kafkaRouter } from './routes/kafka.js'
import { errorHandler } from './middleware/error.js'
import { getProducer } from './kafka/producer.js'
import { startConsumer } from './kafka/consumer.js'
import { createWsServer } from './websocket/server.js'
import { startRelay } from './outbox/relay.js'
import { handlePaymentWebhook } from './services/order.service.js'
import { handleInventoryReserved } from './services/order.service.js'
import { simulateInventoryReservation } from './services/inventory.js'

const app = express()
app.use(express.json())
app.use(express.static('public'))

app.use('/orders', ordersRouter)
app.use('/webhooks', webhooksRouter)
app.use('/outbox', outboxRouter)
app.use('/dlq', dlqRouter)
app.use('/kafka', kafkaRouter)

app.get('/health', (_req, res) => res.json({ status: 'ok' }))

app.use(errorHandler)

async function start(): Promise<void> {
  await getProducer()

  await startConsumer(
    [config.topics.paymentConfirmed, config.topics.inventoryReserved],
    async (topic, payload, correlationId) => {
      if (topic === config.topics.paymentConfirmed) {
        // After payment confirmed, trigger inventory service.
        // T-06: simulateInventoryReservation may throw → consumer catch → DLQ.
        const p = payload as { orderId: string }
        await simulateInventoryReservation(p.orderId)
      }
      if (topic === config.topics.inventoryReserved) {
        await handleInventoryReserved(correlationId)
      }
    }
  )

  createWsServer(config.port + 1)
  startRelay()

  app.listen(config.port, () => {
    console.log(`temporal-failure-lab listening on :${config.port}`)
    console.log(`WebSocket on :${config.port + 1}`)
    console.log(`Outbox relay started (${config.outbox.relayIntervalMs}ms interval)`)
  })
}

start().catch(console.error)
