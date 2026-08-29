import { Kafka, Consumer, EachMessagePayload } from 'kafkajs'
import { config } from '../config/env.js'
import { addToDLQ } from '../dlq/store.js'

const kafka = new Kafka({ clientId: config.kafka.clientId, brokers: config.kafka.brokers })

export type MessageHandler = (topic: string, payload: unknown, correlationId: string) => Promise<void>

let consumer: Consumer | null = null
const handlers = new Map<string, MessageHandler>()
let subscribedTopics: string[] = []
let paused = false

export function registerHandler(topic: string, handler: MessageHandler): void {
  handlers.set(topic, handler)
}

// T-07: Simulate Kafka consumer group rebalancing.
// During a real rebalance, the consumer stops processing for 5–30 seconds.
// Pause/resume lets tests observe the "rebalancing window" without multi-process setup.
export function pauseConsumer(): void {
  if (!consumer || paused) return
  consumer.pause(subscribedTopics.map(topic => ({ topic })))
  paused = true
}

export function resumeConsumer(): void {
  if (!consumer || !paused) return
  consumer.resume(subscribedTopics.map(topic => ({ topic })))
  paused = false
}

export function isConsumerPaused(): boolean {
  return paused
}

export async function startConsumer(topics: string[], defaultHandler?: MessageHandler): Promise<void> {
  consumer = kafka.consumer({ groupId: config.kafka.groupId })
  subscribedTopics = [...topics]
  await consumer.connect()

  for (const topic of topics) {
    await consumer.subscribe({ topic, fromBeginning: false })
  }

  await consumer.run({
    eachMessage: async ({ topic, message }: EachMessagePayload) => {
      const handler = handlers.get(topic) ?? defaultHandler
      if (!handler || !message.value) return

      let event: { payload: unknown; correlationId: string; eventType?: string } = {
        payload: null,
        correlationId: '',
      }
      try {
        event = JSON.parse(message.value.toString())
        await handler(topic, event.payload, event.correlationId)
      } catch (err) {
        // T-06: consumer failure → DLQ instead of silent drop.
        // Order stays at current status indefinitely — no visible signal.
        // Check GET /dlq to inspect stuck messages; POST /dlq/:id/replay to recover.
        const error = err instanceof Error ? err.message : String(err)
        addToDLQ({
          topic,
          eventType: event.eventType ?? 'unknown',
          payload: event.payload,
          correlationId: event.correlationId,
          error,
        })
        console.error(`Consumer error on ${topic} → DLQ:`, error)
      }
    },
  })
}

export async function disconnectConsumer(): Promise<void> {
  await consumer?.disconnect()
  consumer = null
}
