import { Router, Request, Response } from 'express'
import { PaymentWebhookPayload } from '../types.js'
import { handlePaymentWebhook } from '../services/order.service.js'

export const webhooksRouter = Router()

// POST /webhooks/payment — simulates payment gateway callback
// The SUT intentionally accepts duplicate webhooks to expose idempotency bugs
webhooksRouter.post('/payment', async (req: Request, res: Response) => {
  const payload = req.body as PaymentWebhookPayload
  await handlePaymentWebhook(payload)
  res.status(200).json({ received: true })
})
