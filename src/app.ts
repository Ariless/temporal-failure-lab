import express from 'express'
import { config } from './config/env.js'
import { ordersRouter } from './routes/orders.js'
import { webhooksRouter } from './routes/webhooks.js'
import { outboxRouter } from './routes/outbox.js'
import { dlqRouter } from './routes/dlq.js'
import { kafkaRouter } from './routes/kafka.js'
import { errorHandler } from './middleware/error.js'
import { getProducer, disconnectProducer } from './kafka/producer.js'
import { startConsumer, disconnectConsumer } from './kafka/consumer.js'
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

// Leave the consumer group on the way out. Without this, killing the process
// keeps a dead member in the group until the session timeout expires (~30s),
// and the next start spends that window in a rebalance consuming nothing —
// a frozen pipeline that looks exactly like T-07 but is only the last run
// failing to hang up.
let shuttingDown = false
async function shutdown(signal: string): Promise<void> {
  if (shuttingDown) return
  shuttingDown = true
  console.log(`${signal} received — leaving the consumer group`)
  try {
    await disconnectConsumer()
    await disconnectProducer()
  } catch (err) {
    console.error('Shutdown error:', err)
  }
  process.exit(0)
}

process.on('SIGINT',  () => { void shutdown('SIGINT') })
process.on('SIGTERM', () => { void shutdown('SIGTERM') })

start().catch(console.error)
