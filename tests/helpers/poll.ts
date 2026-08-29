// Polling helpers for temporal tests.
// Most assertions in this suite cannot be `expect(x).toBe(y)` — they need to wait
// for eventually-consistent state: Kafka consumer lag, ES refresh delay, WebSocket delivery.

export interface PollOptions {
  intervalMs?: number
  timeoutMs?: number
}

// Polls until predicate returns true or timeout is reached.
// Throws on timeout so the test fails with a clear message.
export async function pollUntil(
  predicate: () => Promise<boolean>,
  message: string,
  { intervalMs = 200, timeoutMs = 5000 }: PollOptions = {}
): Promise<void> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (await predicate()) return
    await sleep(intervalMs)
  }
  throw new Error(`Timed out waiting for: ${message} (${timeoutMs}ms)`)
}

// Polls until the predicate returns a non-null value, then returns it.
export async function pollFor<T>(
  predicate: () => Promise<T | null>,
  message: string,
  options: PollOptions = {}
): Promise<T> {
  const { intervalMs = 200, timeoutMs = 5000 } = options
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const value = await predicate()
    if (value !== null) return value
    await sleep(intervalMs)
  }
  throw new Error(`Timed out waiting for: ${message} (${timeoutMs}ms)`)
}

export const sleep = (ms: number): Promise<void> => new Promise(r => setTimeout(r, ms))
