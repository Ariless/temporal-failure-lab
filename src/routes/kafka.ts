import { Router, Request, Response } from 'express'
import { pauseConsumer, resumeConsumer, isConsumerPaused } from '../kafka/consumer.js'

export const kafkaRouter = Router()

kafkaRouter.get('/status', (_req: Request, res: Response) => {
  res.json({
    consumer: {
      paused: isConsumerPaused(),
      status: isConsumerPaused() ? 'rebalancing' : 'running',
    },
  })
})

// Simulate Kafka consumer group rebalancing — pause consumption.
// In production this happens automatically when a consumer joins/leaves the group.
// During the pause window, messages accumulate in Kafka but are not processed.
// Orders created during this window will be stuck at their current status.
kafkaRouter.post('/pause', (_req: Request, res: Response) => {
  pauseConsumer()
  res.json({ consumer: { paused: true, status: 'rebalancing' } })
})

kafkaRouter.post('/resume', (_req: Request, res: Response) => {
  resumeConsumer()
  res.json({ consumer: { paused: false, status: 'running' } })
})
