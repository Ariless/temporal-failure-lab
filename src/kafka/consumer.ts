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

export interface TopicLag {
  topic: string
  /** Messages published but not yet committed by this consumer group. */
  lag: number
  /** Highest offset in the topic — everything that has been produced. */
  logEndOffset: number
  /** Where the group has committed to. -1 when it has committed nothing yet. */
  committedOffset: number
}

// Consumer lag, per subscribed topic.
//
// Without this, a test that wants to know whether the pipeline is behind can
// only poll an order and guess. Lag turns "the pipeline is frozen" from an
// inference drawn after a timeout into a number that can be asserted directly:
// during a rebalancing window (T-07) lag climbs while the API stays healthy,
// and a test can watch it climb rather than waiting for a status that will
// never arrive.
export async function getConsumerLag(): Promise<TopicLag[]> {
  if (!consumer) return []

  const admin = kafka.admin()
  await admin.connect()
  try {
    const result: TopicLag[] = []

    for (const topic of subscribedTopics) {
      const [ends, committed] = await Promise.all([
        admin.fetchTopicOffsets(topic),
        admin.fetchOffsets({ groupId: config.kafka.groupId, topics: [topic] }),
      ])

      const committedByPartition = new Map<number, number>()
      for (const entry of committed) {
        for (const part of entry.partitions) {
          committedByPartition.set(part.partition, parseInt(part.offset))
        }
      }

      let lag = 0
      let logEnd = 0
      let commit = 0
      for (const part of ends) {
        const high = parseInt(part.offset)
        // A group that has committed nothing reports -1; it is behind by
        // everything that exists rather than by nothing.
        const current = committedByPartition.get(part.partition) ?? -1
        logEnd += high
        commit += current
        lag += current < 0 ? high : Math.max(0, high - current)
      }

      result.push({ topic, lag, logEndOffset: logEnd, committedOffset: commit })
    }

    return result
  } finally {
    await admin.disconnect()
  }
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
