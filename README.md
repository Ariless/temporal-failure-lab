# temporal-failure-lab

**A deliberately broken async pipeline, and the tests that catch it.** Express + Kafka +
Elasticsearch + WebSocket, with seven intentional temporal defects and a test suite that proves
each one — the class of failure where the system is technically working and the tests still lie.

| | |
| --- | --- |
| **Suite** | 22 tests across 7 files — one file per defect class |
| **Intentional defects** | 7 (`T-01`…`T-07`), catalogued in `docs/TEMPORAL_BUGS.md` |
| **Stack** | TypeScript (`strict`) · Express 5 · KafkaJS · Elasticsearch 8 · `ws` · Vitest |
| **Infrastructure** | Kafka + Zookeeper + Elasticsearch via `docker-compose` |
| **Runnable** | Yes — SUT included, `docker compose up` and `npm test` |

> **Unlike a test suite against a private SUT, this one you can run.** The system under test ships
> with the tests, so every claim below is reproducible on your machine in two commands.

---

## Why this exists

Most API suites test *what* a system returns. This one tests *when*, and in *what order*.

Temporal failures are the ones that survive review: nothing throws, every endpoint returns 200,
logs are clean — and the data is wrong anyway, because a write had not landed yet, a message
arrived twice, or two consumers disagreed about the order of events. The tests that catch these
look nothing like ordinary assertions, and the tests that *don't* catch them flake instead.

This repository isolates that class deliberately. It covers failure modes that a conventional REST
SUT cannot produce at all:

| Failure mode | Needs | Why a REST SUT can't show it |
| --- | --- | --- |
| Eventual consistency (`T-01`, `T-04`) | A search index with refresh lag | No index, no lag — the read path is synchronous |
| Duplicate delivery (`T-02`, `T-05`) | At-least-once transport | A single HTTP request is delivered once |
| Event reordering (`T-03`) | Two independent consumers | With one writer, order is total by construction |
| Silent consumer death (`T-06`) | A consumer and a DLQ | Nothing consumes, so nothing can fail quietly |
| Rebalancing freeze (`T-07`) | A consumer group | Same |

Every row needs a consumer, an index, or an outbox to exist before the bug is even *possible*.

---

## Architecture

```
POST /orders
    │
    ├── in-memory store            (immediate)
    ├── Elasticsearch index        (refresh lag)              ← T-01, T-04
    └── outbox → relay → Kafka: order.created                 ← T-05
              │
              └── payment webhook (may arrive 2–3 times)      ← T-02
                        │
                        └── Kafka: payment.confirmed
                                    │
                                    ├── inventory reservation ← T-03, T-06
                                    └── WebSocket broadcast
```

Order status flow: `pending → payment_pending → paid → reserved → confirmed → shipped`.
Any transition may arrive late or out of order. That is the point.

| Service | Port |
| --- | --- |
| REST API + dashboard | 3001 |
| WebSocket | 3002 |
| Kafka | 9092 |
| Elasticsearch | 9200 |

---

## The seven defects

All seven are permanent educational artifacts, documented in full — with a wrong test and a right
test for each — in [`docs/TEMPORAL_BUGS.md`](docs/TEMPORAL_BUGS.md).

| ID | Defect | What it teaches | Test |
| --- | --- | --- | --- |
| **T-01** | `indexOrder()` does not force `refresh=true` | ES eventual consistency; why `pollUntil` replaces a bare assert | `elasticsearch-refresh.test.ts` |
| **T-02** | Payment webhook can be delivered 2–3 times | Idempotency under at-least-once transport | `webhook-idempotency.test.ts` |
| **T-03** | `inventory.reserved` may land before `payment.confirmed` | Status-ordering invariants under consumer lag | `race-condition.test.ts` |
| **T-04** | `indexOrder()` in `updateOrderStatus()` is not awaited | Fire-and-forget writes and stale reads | `fire-and-forget.test.ts` |
| **T-05** | Outbox relay: `publish` and `markSent` are not atomic | At-least-once delivery as a contract, not a bug | `outbox.test.ts` |
| **T-06** | A throwing consumer strands the order at `paid` | Silent failure; DLQ as the observability fix | `dlq.test.ts` |
| **T-07** | Consumer group pause freezes the pipeline without errors | Rebalancing windows; healthy API, stalled data | `rebalancing.test.ts` |

`T-06` and `T-07` are the interesting ones: the API stays green throughout. `GET /orders/:id`
returns `200`, no log line fires, and the order simply never advances. The only signal is an
invariant the test knows to check.

---

## Running it

Requires Node 20+ and Docker.

```bash
npm install
npm run infra:up                  # Kafka + Zookeeper + Elasticsearch
# wait for ES:
until curl -sf localhost:9200/_cluster/health | grep -q yellow; do sleep 2; done
npm run dev                       # API + WebSocket + relay + dashboard
npm test                          # vitest run
```

Open **http://localhost:3001** for the dashboard: Orders / Outbox / DLQ tabs, one-click scenarios
for each defect, relay and consumer controls, and a live event log fed by the WebSocket. `T-01`
renders as a measured gap — direct lookup returns in single-digit milliseconds while the indexed
search lags several hundred behind.

---

## Find-the-bug mode

The suite is the answer key, so there is a mode that hides it. One defect is armed at random and
not revealed; the exercise is to write the test that catches it.

```bash
npm run challenge                 # arm a random defect
npm run challenge -- T-04         # or a specific one
npm run dev:challenge             # run the SUT with it armed
npm run challenge:reveal          # show the answer and the reference test
```

Progressive hints are available with `--hint N`. Scratch work goes in
`tests/challenge/my-test.test.ts`, which is git-ignored.

---

## How the tests are written

The rule the whole suite is built on:

> **Never make a bare assertion on eventually-consistent state.**

```ts
// Wrong — passes locally, flakes in CI:
await post('/orders', payload)
const results = await get('/orders/search?status=pending')
expect(results.body.total).toBe(1)

// Right — the wait is part of the assertion:
await post('/orders', payload)
await pollUntil(
  async () => (await get('/orders/search?status=pending')).body.total > 0,
  'order appears in ES search',
  { timeoutMs: config.elasticsearch.refreshDelay * 3 },
)
```

Timeouts are derived from `src/config/env.ts`, never hardcoded — a magic `3000` is a test that
breaks when the environment changes. Seven patterns, each with a wrong and a right example, are
documented in [`docs/TESTING_PATTERNS.md`](docs/TESTING_PATTERNS.md): `pollUntil`, `pollFor`,
idempotency checks, out-of-order injection, outbox pause/resume, DLQ inspect-and-replay, and
consumer pause/resume.

---

## Structure

```
src/
  app.ts                    entry point — Express + Kafka + WebSocket + static
  config/env.ts             every timeout and threshold
  types.ts                  Order, KafkaEvent, WebSocketMessage, PaymentWebhookPayload
  kafka/                    producer, consumer (DLQ on error, pause/resume)
  elastic/client.ts         indexOrder, searchOrdersByStatus, forceRefresh
  outbox/                   store + relay (pause, resume, run-once)
  dlq/store.ts              dead letter queue
  websocket/server.ts       broadcast
  routes/                   orders, webhooks, outbox, dlq, kafka
  services/                 order.service, inventory
  challenge/faults.ts       fault injection for find-the-bug mode

tests/
  helpers/                  pollUntil, pollFor, sleep, HTTP client
  temporal/                 one file per defect class (T-01…T-07)
  challenge/                scratch space for find-the-bug mode

public/index.html           dashboard
scripts/                    challenge, challenge-reveal
docs/                       architecture, defect catalogue, test patterns
```

---

## Documentation

- [Architecture](docs/ARCHITECTURE.md) — components, endpoints, status flow, configuration
- [Defect catalogue](docs/TEMPORAL_BUGS.md) — all seven, with wrong and right tests
- [Testing patterns](docs/TESTING_PATTERNS.md) — seven patterns and the mistakes they replace
