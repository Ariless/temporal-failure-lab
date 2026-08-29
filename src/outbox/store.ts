import { v4 as uuid } from 'uuid'

export type OutboxStatus = 'pending' | 'sent' | 'failed'

export interface OutboxEntry {
  id: string
  topic: string
  eventType: string
  payload: unknown
  correlationId: string
  status: OutboxStatus
  createdAt: string
  publishedAt?: string
}

const outbox = new Map<string, OutboxEntry>()

export function addToOutbox(
  topic: string,
  eventType: string,
  payload: unknown,
  correlationId: string,
): OutboxEntry {
  const entry: OutboxEntry = {
    id: uuid(),
    topic,
    eventType,
    payload,
    correlationId,
    status: 'pending',
    createdAt: new Date().toISOString(),
  }
  outbox.set(entry.id, entry)
  return entry
}

export function getPending(): OutboxEntry[] {
  return [...outbox.values()].filter(e => e.status === 'pending')
}

export function markSent(id: string): void {
  const entry = outbox.get(id)
  if (!entry) return
  entry.status = 'sent'
  entry.publishedAt = new Date().toISOString()
}

export function markFailed(id: string): void {
  const entry = outbox.get(id)
  if (entry) entry.status = 'failed'
}

export function getAllEntries(): OutboxEntry[] {
  return [...outbox.values()].sort((a, b) => b.createdAt.localeCompare(a.createdAt))
}

export function clearOutbox(): void {
  outbox.clear()
}
