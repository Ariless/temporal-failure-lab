import { Router, Request, Response } from 'express'
import { getAllEntries, getPending } from '../outbox/store.js'
import { pauseRelay, resumeRelay, isRelayPaused, runRelayOnce } from '../outbox/relay.js'

export const outboxRouter = Router()

outboxRouter.get('/', (_req: Request, res: Response) => {
  const entries = getAllEntries()
  res.json({
    relay: { paused: isRelayPaused() },
    counts: {
      total:   entries.length,
      pending: entries.filter(e => e.status === 'pending').length,
      sent:    entries.filter(e => e.status === 'sent').length,
      failed:  entries.filter(e => e.status === 'failed').length,
    },
    entries,
  })
})

outboxRouter.get('/pending', (_req: Request, res: Response) => {
  res.json(getPending())
})

outboxRouter.post('/pause', (_req: Request, res: Response) => {
  pauseRelay()
  res.json({ relay: { paused: true } })
})

outboxRouter.post('/resume', (_req: Request, res: Response) => {
  resumeRelay()
  res.json({ relay: { paused: false } })
})

// Manually trigger one relay run — useful for demos and tests
outboxRouter.post('/relay', async (_req: Request, res: Response) => {
  const result = await runRelayOnce()
  res.json(result)
})
