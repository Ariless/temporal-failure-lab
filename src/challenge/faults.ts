// Challenge mode fault configuration.
// When CHALLENGE_BUG env var is set, the corresponding protection is disabled.
// T-01, T-04, T-05, T-07 are always present in the SUT — no fault needed.
// T-02, T-03, T-06 have guards that challenge mode removes.

export type ChallengeBug =
  | 'T-01' | 'T-02' | 'T-03' | 'T-04'
  | 'T-05' | 'T-06' | 'T-07'
  | null

export const CHALLENGE_BUG: ChallengeBug =
  (process.env.CHALLENGE_BUG as ChallengeBug) ?? null

export const challengeFaults = {
  // T-02: idempotency check disabled — same webhook processed multiple times
  skipIdempotencyCheck: CHALLENGE_BUG === 'T-02',

  // T-03: race condition guard disabled — inventory can arrive before payment
  skipRaceConditionGuard: CHALLENGE_BUG === 'T-03',

  // T-06: inventory always fails — orders permanently stuck at 'paid'
  alwaysFailInventory: CHALLENGE_BUG === 'T-06',
}

if (CHALLENGE_BUG) {
  console.log(`[challenge] Bug active: ${CHALLENGE_BUG} — system has a fault. Find it.`)
}
