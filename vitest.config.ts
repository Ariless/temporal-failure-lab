import { defineConfig } from 'vitest/config'

export default defineConfig({
  test: {
    // The suite runs against ONE shared SUT instance with global state:
    // a single Kafka consumer, one outbox relay, one in-memory order store.
    // Several scenarios manipulate that state process-wide — POST /kafka/pause
    // (T-07) freezes the consumer for everything, and a paused relay (T-05)
    // holds back every pending event. Run in parallel and those side effects
    // land in whichever file happens to be running: T-06 then finds an empty
    // DLQ, because a frozen consumer never reaches the code that fails.
    // Serial execution is a correctness requirement here, not a speed setting.
    fileParallelism: false,

    // Temporal assertions wait on real infrastructure — ES refresh, Kafka
    // round trips, a pause/resume cycle. The 5s default cuts them off before
    // the behaviour under test has had a chance to occur.
    testTimeout: 30_000,
    hookTimeout: 30_000,

    include: ['tests/**/*.test.ts'],
  },
})
