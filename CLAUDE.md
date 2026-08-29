# Temporal Failure Lab — Claude instructions

## What this project is

An intentionally-broken SUT (System Under Test) demonstrating temporal uncertainty testing: async pipelines where the system is technically working and the tests still lie.

This is an e-commerce order pipeline: Express API + Kafka + Elasticsearch + WebSocket. Every component introduces real-world async hazards — delays, duplicates, out-of-order events.

## Critical rule: never fix the intentional bugs

The following bugs are educational artifacts. Do NOT fix them under any circumstances:

| ID | Location | What it teaches |
|----|----------|----------------|
| T-01 | `src/elastic/client.ts` — `indexOrder()` without `refresh=true` | ES eventual consistency; polling patterns |
| T-02 | `src/services/order.service.ts` — idempotency guard | Duplicate webhook handling |
| T-03 | `src/services/order.service.ts` — `handleInventoryReserved()` | Race condition: inventory before payment |
| T-04 | `src/routes/orders.ts:74` — `updateOrderStatus()` fires `indexOrder()` without `await` | Async write path lag |
| T-05 | `src/outbox/relay.ts` — publish and markSent not atomic | At-least-once delivery |
| T-06 | `src/services/inventory.ts` — `setFailNextInventory()` makes consumer throw → DLQ | Silent consumer failure |
| T-07 | `src/kafka/consumer.ts` — `pauseConsumer()` / `resumeConsumer()` simulate rebalancing | Pipeline freeze during rebalancing window |

If asked to "fix" something, first check if it's one of these. If it is — explain that it's intentional.

## How to run

```bash
# Start infrastructure
npm run infra:up       # Kafka + Elasticsearch via Docker

# Start SUT
npm run dev            # tsx watch on port 3001 (API) + 3002 (WebSocket)

# Run tests
npm test               # vitest run (one-shot)
npm run test:watch     # vitest watch
```

## Key files

| File | Role |
|------|------|
| `src/config/env.ts` | All timeouts and thresholds — tests import from here, never hardcode |
| `src/services/order.service.ts` | Temporal logic: payment webhook handler, inventory handler |
| `src/elastic/client.ts` | ES indexing — intentionally no refresh=true |
| `tests/helpers/poll.ts` | `pollUntil()`, `pollFor()`, `sleep()` — required for any eventual-consistency assertion |
| `tests/helpers/api.ts` | Thin HTTP client for tests |
| `docs/TEMPORAL_BUGS.md` | Full catalogue of all 7 intentional defects (T-01…T-07) with correct/incorrect test examples |
| `docs/ARCHITECTURE.md` | System components, API endpoints, order status flow |
| `docs/DEFECTS_FOUND.md` | The eight unplanted defects found by running the suite — do not confuse with the planted seven |
| `docs/MEASUREMENTS.md` | Measured timings; check here before claiming anything about how long something takes |
| `vitest.config.ts` | Serial execution is required — the suite shares one stateful SUT |

## Ports

| Service | Port |
|---------|------|
| API | 3001 |
| WebSocket | 3002 |
| Kafka | 9092 |
| Elasticsearch | 9200 |

## Test conventions

- All tests in `tests/temporal/` — one file per bug class
- Never use bare `expect` on eventually-consistent state — always wrap in `pollUntil()` or `pollFor()`
- Import timeouts from `config`, not magic numbers
- File naming: `{bug-class}.test.ts` (e.g., `elasticsearch-refresh.test.ts`)
