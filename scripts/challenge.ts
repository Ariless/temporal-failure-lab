import { writeFileSync, existsSync, readFileSync } from 'fs'

const BUGS = ['T-01', 'T-02', 'T-03', 'T-04', 'T-05', 'T-06', 'T-07'] as const
type BugId = typeof BUGS[number]

const HINTS: Record<BugId, string[]> = {
  'T-01': [
    'Something returns the wrong result immediately after a write.',
    'The bug is in the search layer, not the write layer.',
    'Creating a resource and searching for it right after — what do you see?',
  ],
  'T-02': [
    'The same operation produces a different outcome when repeated.',
    'The bug is in how the system handles duplicate requests.',
    'What happens if you send the same webhook twice?',
  ],
  'T-03': [
    'Two events arrive. One arrives too early and the system accepts it anyway.',
    'The bug is about event ordering in the payment pipeline.',
    'What if inventory confirmation arrives before payment confirmation?',
  ],
  'T-04': [
    'Search returns stale data right after a state change.',
    'The bug involves an async write that is not awaited.',
    'Change an order status — does search immediately reflect the new status?',
  ],
  'T-05': [
    'An event is published — but what if the process crashes right after?',
    'The bug is in the delivery guarantee of async events.',
    'Look at the outbox: when does an entry move from pending to sent?',
  ],
  'T-06': [
    'Orders stop progressing past a certain status. No errors visible.',
    'The bug is in the consumer pipeline, not the HTTP layer.',
    'Create and pay an order — does it reach confirmed? Check /dlq.',
  ],
  'T-07': [
    'The system freezes silently. No crash, no errors, no timeout.',
    'The bug is about the Kafka consumer stopping without explanation.',
    'Check /kafka/status — what does the consumer say about itself?',
  ],
}

const BUG_CATEGORIES: Record<BugId, string> = {
  'T-01': 'eventual consistency',
  'T-02': 'idempotency',
  'T-03': 'event ordering',
  'T-04': 'async write lag',
  'T-05': 'at-least-once delivery',
  'T-06': 'consumer failure / DLQ',
  'T-07': 'consumer group rebalancing',
}

// Parse args
const args = process.argv.slice(2)
const hintArg = args.find(a => a.startsWith('--hint'))
const hintLevel = hintArg ? parseInt(hintArg.split('=')[1] ?? args[args.indexOf(hintArg) + 1] ?? '1') : 1
const explicitBug = args.find(a => BUGS.includes(a as BugId)) as BugId | undefined
const listMode = args.includes('--list')

if (listMode) {
  console.log('\nAvailable bugs:')
  BUGS.forEach(b => console.log(`  ${b}  — ${BUG_CATEGORIES[b]}`))
  console.log('\nUsage: npm run challenge [BUG_ID] [--hint N]')
  process.exit(0)
}

// Pick bug
let bugId: BugId
if (explicitBug) {
  bugId = explicitBug
} else if (existsSync('.challenge.env')) {
  // Resume existing challenge
  const existing = readFileSync('.challenge.env', 'utf8').match(/CHALLENGE_BUG=(\w+-\d+)/)?.[1] as BugId | undefined
  bugId = existing ?? BUGS[Math.floor(Math.random() * BUGS.length)]
} else {
  bugId = BUGS[Math.floor(Math.random() * BUGS.length)]
}

// Write .challenge.env
writeFileSync('.challenge.env', `CHALLENGE_BUG=${bugId}\n`)

const now = new Date().toTimeString().slice(0, 8)
const hint = HINTS[bugId][Math.min(hintLevel - 1, HINTS[bugId].length - 1)]

console.log(`
╔═══════════════════════════════════════════════════════════╗
║            TEMPORAL FAILURE LAB — CHALLENGE               ║
╚═══════════════════════════════════════════════════════════╝

  A bug has been activated. You don't know which one.
  The system will not tell you. Find it.

── Your task ─────────────────────────────────────────────────

  1. Start the SUT with the bug active:
       npm run dev:challenge

  2. Write a test that catches it:
       File:  tests/challenge/my-test.test.ts
       Tag:   @challenge

  3. Run your test:
       npx vitest run tests/challenge/my-test.test.ts

  4. Reveal the answer when you're ready:
       npm run challenge:reveal

── Rules ─────────────────────────────────────────────────────

  ✓  Your test must FAIL on the broken SUT
  ✓  Your test must PASS when the bug is fixed
  ✗  No looking at docs/TEMPORAL_BUGS.md until you're done
  ✗  No looking at tests/temporal/ until you're done

── Hint (level ${hintLevel} of ${HINTS[bugId].length}) ──────────────────────────────────────────

  ${hint}

  ${hintLevel < HINTS[bugId].length
    ? `Next hint: npm run challenge -- --hint ${hintLevel + 1}`
    : '(maximum hint level reached)'}

─────────────────────────────────────────────────────────────
  Bug: [hidden]     Category: [hidden]     Started: ${now}
─────────────────────────────────────────────────────────────
`)
