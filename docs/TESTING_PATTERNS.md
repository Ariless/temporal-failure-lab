# Testing Patterns for Temporal Systems

Temporal systems behave differently from stateless APIs: correct behaviour depends on *when* things happen, not just *what* happens. A test that asserts too early will fail intermittently. A test that never asserts the right thing will always pass. Both are worse than a test that fails consistently.

---

## The core rule

**Never make a bare assertion on eventually-consistent state.**

```ts
// Wrong — will flake:
await post('/orders', payload)
const results = await get('/orders/search?status=pending')
expect(results).toHaveLength(1)

// Right — poll until consistent:
await post('/orders', payload)
await pollUntil(
  async () => {
    const r = await get('/orders/search?status=pending')
    return r.some(o => o.id === order.id)
  },
  'order appears in ES search'
)
```

---

## Pattern 1 — `pollUntil`: wait for a condition

Use when you need to wait for a boolean condition to become true.

```ts
import { pollUntil } from '../helpers/poll.js'
import { config } from '../../src/config/env.js'

await pollUntil(
  async () => {
    const order = await get(`/orders/${orderId}`)
    return order.status === 'confirmed'
  },
  `order ${orderId} reaches confirmed`,
  { timeoutMs: config.elasticsearch.refreshDelay * 3 }
)
```

**When:** ES search, Kafka consumer delivery, WebSocket notification, outbox relay processing.

---

## Pattern 2 — `pollFor`: wait for a value

Use when you need the value itself, not just a boolean.

```ts
import { pollFor } from '../helpers/poll.js'

const confirmedOrder = await pollFor(
  async () => {
    const order = await get(`/orders/${orderId}`)
    return order.status === 'confirmed' ? order : null
  },
  `order ${orderId} reaches confirmed`
)

expect(confirmedOrder.totalAmount).toBe(50)
```

**When:** you need to assert on the final value, not just that a condition was reached.

---

## Pattern 3 — Idempotency check: send twice, expect one effect

Use to test duplicate event handling: webhooks, Kafka messages, API retries.

```ts
const webhookPayload = { orderId, paymentId, status: 'success', idempotencyKey }

await post('/webhooks/payment', webhookPayload)
await post('/webhooks/payment', webhookPayload)  // duplicate

await pollUntil(
  async () => (await get(`/orders/${orderId}`)).status === 'paid',
  'order reaches paid'
)

const final = await get(`/orders/${orderId}`)
// Status should not have jumped past 'paid' due to double processing
expect(['paid', 'reserved', 'confirmed']).toContain(final.status)
```

**When:** T-02 duplicate webhook, any at-least-once delivery system.

---

## Pattern 4 — Out-of-order injection: call handlers directly

When you need to test a race condition, don't wait for Kafka to deliver messages out of order — call the service handlers directly in the wrong sequence.

```ts
import { handleInventoryReserved, handlePaymentWebhook } from '../../src/services/order.service.js'
import { orders } from '../../src/routes/orders.js'

// Create an order that hasn't been paid yet
const order = await createOrder()

// Simulate: inventory.reserved arrives BEFORE payment.confirmed
await handleInventoryReserved(order.id)

// Order should NOT be in 'reserved' — payment hasn't happened
const current = orders.get(order.id)
expect(current?.status).toBe('pending')  // invariant preserved
```

**When:** T-03 inventory before payment, any multi-step pipeline with ordering guarantees.

---

## Pattern 5 — Outbox pause/resume: control event delivery

Use to verify that business logic and event delivery are decoupled.

```ts
// Pause the relay — events go to outbox but not Kafka
await post('/outbox/pause', {})

const order = await createOrder()

// Order exists in memory
const direct = await get(`/orders/${order.id}`)
expect(direct.id).toBe(order.id)

// But outbox entry is still pending — downstream hasn't been notified
const { entries } = await get('/outbox')
const entry = entries.find(e => e.correlationId === order.id)
expect(entry?.status).toBe('pending')

// Resume relay — event flows
await post('/outbox/resume', {})
await post('/outbox/relay', {})  // trigger immediately instead of waiting for interval

await pollUntil(
  async () => {
    const { entries } = await get('/outbox')
    return entries.find(e => e.correlationId === order.id)?.status === 'sent'
  },
  'outbox entry marked sent'
)
```

**When:** T-05, any test of the outbox pattern, verifying at-least-once delivery contract.

---

## Pattern 6 — DLQ inspect and replay: verify consumer failure recovery

Use when testing that a failed consumer message is captured and replayable, not silently dropped.

```ts
// Arm failure — next inventory reservation will throw
await post('/dlq/test/fail-next-inventory', {})

const order = await createOrder()
await payOrder(order)

// HTTP path works — order reaches 'paid'
await pollUntil(
  async () => (await get(`/orders/${order.id}`)).status === 'paid',
  'order reaches paid',
  { timeoutMs: 5000 }
)

// Allow consumer time to process and fail
await sleep(1500)

// Order stuck — no signal, system appears healthy
const stuck = await get(`/orders/${order.id}`)
expect(stuck.status).toBe('paid')
expect(stuck.status).not.toBe('confirmed')

// DLQ has the entry — only way to see what's broken
const dlq = await get('/dlq')
const entry = dlq.entries.find(e => e.payload?.orderId === order.id)
expect(entry).toBeDefined()
expect(entry.error).toContain('unavailable')

// Replay — re-runs the consumer handler
const result = await post(`/dlq/${entry.id}/replay`, {})
expect(result.replayed).toBe(true)

// Order recovers
await pollUntil(
  async () => {
    const o = await get(`/orders/${order.id}`)
    return o.status === 'confirmed' || o.status === 'reserved'
  },
  'order recovers after DLQ replay',
  { timeoutMs: 5000 }
)

// Entry removed from DLQ after successful replay
const afterReplay = await get('/dlq')
expect(afterReplay.entries.find(e => e.id === entry.id)).toBeUndefined()
```

**When:** T-06 DLQ, any at-least-once consumer with error handling, verifying recovery path exists.

**Key assertion:** after replay, check DLQ entry is gone AND order reached the expected state. One without the other is incomplete.

---

## Pattern 7 — Consumer pause/resume: simulate rebalancing window

Use to test pipeline behaviour when the Kafka consumer stops processing (rebalancing, crash, deploy).

```ts
import { sleep } from '../helpers/poll.js'

// Simulate rebalancing — consumer stops
await post('/kafka/pause', {})

const order = await createOrder()
await payOrder(order)

// HTTP path is unaffected — order reaches 'paid'
await pollUntil(
  async () => (await get(`/orders/${order.id}`)).status === 'paid',
  'order reaches paid via HTTP',
  { timeoutMs: 5000 }
)

// Consumer paused → downstream events not processed → stuck
await sleep(1500)
const stuck = await get(`/orders/${order.id}`)
expect(stuck.status).toBe('paid')
expect(stuck.status).not.toBe('confirmed')

// Simulate rebalancing complete — consumer resumes, processes backlog
await post('/kafka/resume', {})

// Pipeline recovers automatically — no data loss
await pollUntil(
  async () => {
    const o = await get(`/orders/${order.id}`)
    return o.status === 'confirmed' || o.status === 'reserved'
  },
  'order recovers after rebalancing',
  { timeoutMs: 8000 }
)
```

**When:** T-07 rebalancing, testing eventual delivery guarantees, verifying pipeline is self-healing.

**Always call `POST /kafka/resume` in `afterEach`** — a paused consumer will break all subsequent tests that depend on Kafka delivery.

```ts
afterEach(async () => {
  await post('/kafka/resume', {})
})
```

---

## Common mistakes

### Hardcoding delays

```ts
// Wrong:
await sleep(1000)
const results = await get('/orders/search?status=pending')

// Right:
await pollUntil(
  async () => { ... },
  'description',
  { timeoutMs: config.elasticsearch.refreshDelay * 3 }
)
```

Hardcoded `sleep` is fragile: too short → flake on slow CI, too long → slow suite. Polling with a timeout adapts to actual system speed.

### Hardcoding timeout values

```ts
// Wrong:
{ timeoutMs: 5000 }

// Right:
{ timeoutMs: config.elasticsearch.refreshDelay * 3 }
```

Timeouts must come from `config`. Tests that hardcode numbers will break when environment variables change.

### Asserting on state that hasn't had time to propagate

```ts
// Wrong — status may still be 'pending':
const order = await post('/orders', payload)
expect(order.status).toBe('paid')  // will always fail

// Right — wait for the async pipeline:
const order = await post('/orders', payload)
await payOrder(order.id)
await pollUntil(
  async () => (await get(`/orders/${order.id}`)).status === 'paid',
  'order paid'
)
```

### Confusing direct lookup with search

`GET /orders/:id` reads from in-memory store — always immediate.
`GET /orders/search` reads from Elasticsearch — subject to refresh delay.

These are not interchangeable. Use the right endpoint for what you're testing.

---

## Timeout guidelines

| Scenario | Recommended timeout |
|----------|--------------------|
| ES refresh delay | `config.elasticsearch.refreshDelay * 3` |
| Kafka consumer delivery | 5000ms |
| Outbox relay (1 interval) | `config.outbox.relayIntervalMs * 3` |
| WebSocket notification | 3000ms |
| DLQ entry appears after failure | 1500–2000ms `sleep` then assert |
| Recovery after rebalancing | 8000ms (consumer resumes + processes backlog) |

---

## Test file structure

Each test file covers one bug class. Name the file after the bug, not the feature:

```
tests/temporal/
  elasticsearch-refresh.test.ts   — T-01: ES eventual consistency
  webhook-idempotency.test.ts     — T-02: duplicate webhook
  race-condition.test.ts          — T-03: inventory before payment (unit, vi.mock)
  fire-and-forget.test.ts         — T-04: async ES update after status change
  outbox.test.ts                  — T-05: outbox relay at-least-once
  dlq.test.ts                     — T-06: DLQ inspect and replay
  rebalancing.test.ts             — T-07: consumer group rebalancing window
```

Tag every test with `@temporal` and the specific bug ID for easy filtering:

```ts
it('order appears in ES search after refresh @temporal @t01', async () => { ... })
```
