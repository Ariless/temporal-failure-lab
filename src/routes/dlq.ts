import { Router, Request, Response } from 'express'
import {
  getAllDLQ,
  getDLQEntry,
  removeDLQEntry,
  incrementRetry,
} from '../dlq/store.js'
import { setFailNextInventory } from '../services/inventory.js'
import { handlePaymentWebhook } from '../services/order.service.js'
import { handleInventoryReserved } from '../services/order.service.js'
import { config } from '../config/env.js'
import type { PaymentWebhookPayload } from '../types.js'

export const dlqRouter = Router()

dlqRouter.get('/', (_req: Request, res: Response) => {
  const entries = getAllDLQ()
  res.json({
    counts: {
      total: entries.length,
    },
    entries,
  })
})

// Replay one DLQ entry — re-runs the original consumer handler.
// If successful, removes the entry from DLQ.
// T-06: replay is not atomic — if the handler succeeds but remove() is interrupted,
// the entry stays in DLQ and will be replayed again. At-least-once applies here too.
dlqRouter.post('/:id/replay', async (req: Request<{ id: string }>, res: Response) => {
  const entry = getDLQEntry(req.params.id)
  if (!entry) return res.status(404).json({ error: 'DLQ entry not found' })

  incrementRetry(req.params.id)

  try {
    if (entry.topic === config.topics.paymentConfirmed) {
      await handlePaymentWebhook(entry.payload as PaymentWebhookPayload)
    } else if (entry.topic === config.topics.inventoryReserved) {
      await handleInventoryReserved(entry.correlationId)
    } else {
      // Generic replay: log and discard
      console.log(`DLQ replay: no handler for topic ${entry.topic}`)
    }

    // Replay successful — remove from DLQ
    removeDLQEntry(req.params.id)
    return res.json({ replayed: true, entryId: req.params.id })
  } catch (err) {
    const error = err instanceof Error ? err.message : String(err)
    return res.status(500).json({ replayed: false, error, retryCount: entry.retryCount })
  }
})

dlqRouter.delete('/:id', (req: Request<{ id: string }>, res: Response) => {
  const entry = getDLQEntry(req.params.id)
  if (!entry) return res.status(404).json({ error: 'DLQ entry not found' })
  removeDLQEntry(req.params.id)
  return res.json({ discarded: true })
})

// Test-only endpoint: make the next inventory reservation fail.
// Triggers T-06 — the inventory service "goes down" for one message.
dlqRouter.post('/test/fail-next-inventory', (_req: Request, res: Response) => {
  setFailNextInventory()
  res.json({ ok: true, message: 'Next inventory reservation will fail → DLQ' })
})
