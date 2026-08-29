import { Kafka, Producer } from 'kafkajs'
import { config } from '../config/env.js'
import { KafkaEvent } from '../types.js'
import { v4 as uuid } from 'uuid'

const kafka = new Kafka({ clientId: config.kafka.clientId, brokers: config.kafka.brokers })

let producer: Producer | null = null

export async function getProducer(): Promise<Producer> {
  if (!producer) {
    producer = kafka.producer()
    await producer.connect()
  }
  return producer
}

export async function publishEvent<T>(
  topic: string,
  payload: T,
  eventType: string,
  correlationId?: string,
): Promise<void> {
  const p = await getProducer()
  const event: KafkaEvent<T> = {
    eventId:       uuid(),
    eventType,
    payload,
    timestamp:     new Date().toISOString(),
    correlationId: correlationId ?? uuid(),
  }
  await p.send({
    topic,
    messages: [{ key: event.correlationId, value: JSON.stringify(event) }],
  })
}

export async function disconnectProducer(): Promise<void> {
  await producer?.disconnect()
  producer = null
}
