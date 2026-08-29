import { v4 as uuid } from 'uuid'

export interface DLQEntry {
  id: string
  topic: string
  eventType: string
  payload: unknown
  correlationId: string
  error: string
  retryCount: number
  createdAt: string
  lastAttemptAt: string
}

const dlq = new Map<string, DLQEntry>()

export function addToDLQ(entry: {
  topic: string
  eventType: string
  payload: unknown
  correlationId: string
  error: string
}): DLQEntry {
  const record: DLQEntry = {
    id: uuid(),
    ...entry,
    retryCount: 0,
    createdAt: new Date().toISOString(),
    lastAttemptAt: new Date().toISOString(),
  }
  dlq.set(record.id, record)
  return record
}

export function getAllDLQ(): DLQEntry[] {
  return [...dlq.values()].sort((a, b) => b.createdAt.localeCompare(a.createdAt))
}

export function getDLQEntry(id: string): DLQEntry | undefined {
  return dlq.get(id)
}

export function incrementRetry(id: string): void {
  const entry = dlq.get(id)
  if (!entry) return
  entry.retryCount++
  entry.lastAttemptAt = new Date().toISOString()
}

export function removeDLQEntry(id: string): void {
  dlq.delete(id)
}

export function clearDLQ(): void {
  dlq.clear()
}
