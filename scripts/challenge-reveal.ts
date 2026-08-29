import { existsSync, readFileSync } from 'fs'

const BUGS = ['T-01', 'T-02', 'T-03', 'T-04', 'T-05', 'T-06', 'T-07'] as const
type BugId = typeof BUGS[number]

const TEST_FILES: Record<BugId, string> = {
  'T-01': 'tests/temporal/elasticsearch-refresh.test.ts',
  'T-02': 'tests/temporal/webhook-idempotency.test.ts',
  'T-03': 'tests/temporal/race-condition.test.ts',
  'T-04': 'tests/temporal/fire-and-forget.test.ts',
  'T-05': 'tests/temporal/outbox.test.ts',
  'T-06': 'tests/temporal/dlq.test.ts',
  'T-07': 'tests/temporal/rebalancing.test.ts',
}

const DESCRIPTIONS: Record<BugId, string> = {
  'T-01': 'Elasticsearch Refresh Delay — documents are not immediately searchable after indexing.',
  'T-02': 'Duplicate Webhook — idempotency guard disabled, same webhook processes the order twice.',
  'T-03': 'Race Condition — inventory.reserved accepted before payment.confirmed, status invariant violated.',
  'T-04': 'Fire-and-Forget ES Update — updateOrderStatus() does not await indexOrder(), search returns stale status.',
  'T-05': 'Outbox Relay Not Atomic — publishEvent() and markSent() not atomic, at-least-once delivery.',
  'T-06': 'Consumer Failure → DLQ — inventory service always throws, orders permanently stuck at paid.',
  'T-07': 'Consumer Group Rebalancing — consumer paused simulates rebalancing window, pipeline frozen.',
}

const WHAT_TO_TEST: Record<BugId, string> = {
  'T-01': 'Create an order, then immediately GET /orders/search?status=pending — may return empty.',
  'T-02': 'Send the same payment webhook twice — order status should not jump past expected state.',
  'T-03': 'Call handleInventoryReserved before handlePaymentWebhook — order should not reach reserved.',
  'T-04': 'Update order status, then immediately search by new status — may not find the order yet.',
  'T-05': 'Pause relay, create order — outbox entry should be pending. Resume — should become sent.',
  'T-06': 'Create and pay order — order stays at paid indefinitely. GET /dlq should have an entry.',
  'T-07': 'Pause consumer, pay order — order stays at paid. Resume — order reaches confirmed.',
}

// Read active bug
let bugId: BugId | null = null

const arg = process.argv[2] as BugId | undefined
if (arg && BUGS.includes(arg)) {
  bugId = arg
} else if (existsSync('.challenge.env')) {
  const content = readFileSync('.challenge.env', 'utf8')
  const match = content.match(/CHALLENGE_BUG=(\S+)/)
  bugId = (match?.[1] as BugId) ?? null
}

if (!bugId) {
  console.log('\n  No active challenge found. Run: npm run challenge\n')
  process.exit(1)
}

console.log(`
╔═══════════════════════════════════════════════════════════╗
║            TEMPORAL FAILURE LAB — REVEAL                  ║
╚═══════════════════════════════════════════════════════════╝

── The bug was ───────────────────────────────────────────────

  ${bugId}: ${DESCRIPTIONS[bugId]}

── What to test ──────────────────────────────────────────────

  ${WHAT_TO_TEST[bugId]}

── Reference test ────────────────────────────────────────────

  ${TEST_FILES[bugId]}

── Next steps ────────────────────────────────────────────────

  1. Compare your test approach with the reference test
  2. Restart without challenge mode:  npm run dev
  3. Try a different bug:             npm run challenge

─────────────────────────────────────────────────────────────
`)
