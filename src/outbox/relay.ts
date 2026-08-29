import { getPending, markSent, markFailed } from './store.js'
import { publishEvent } from '../kafka/producer.js'
import { config } from '../config/env.js'

let timer: ReturnType<typeof setInterval> | null = null
let paused = false

export function startRelay(): void {
  if (timer) return
  timer = setInterval(() => { runRelayOnce().catch(console.error) }, config.outbox.relayIntervalMs)
  console.log(`Outbox relay started (interval: ${config.outbox.relayIntervalMs}ms)`)
}

export function stopRelay(): void {
  if (!timer) return
  clearInterval(timer)
  timer = null
}

export function pauseRelay(): void  { paused = true  }
export function resumeRelay(): void { paused = false }
export function isRelayPaused(): boolean { return paused }

export async function runRelayOnce(): Promise<{ processed: number; failed: number }> {
  if (paused) return { processed: 0, failed: 0 }

  const pending = getPending()
  let processed = 0
  let failed = 0

  for (const entry of pending) {
    try {
      // T-05: publish and markSent are not atomic.
      // If the relay is stopped or crashes after publishEvent but before markSent,
      // the entry stays 'pending' and will be published again on the next relay run.
      // This is at-least-once delivery — consumers must handle duplicates.
      await publishEvent(entry.topic, entry.payload, entry.eventType, entry.correlationId)
      markSent(entry.id)
      processed++
    } catch (err) {
      console.error(`Outbox relay: failed to publish ${entry.id}:`, err)
      markFailed(entry.id)
      failed++
    }
  }

  return { processed, failed }
}
