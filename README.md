# temporal-failure-lab

[![CI](https://github.com/Ariless/temporal-failure-lab/actions/workflows/ci.yml/badge.svg)](https://github.com/Ariless/temporal-failure-lab/actions/workflows/ci.yml)

**A deliberately broken async pipeline, and the tests that catch it.** Express + Kafka +
Elasticsearch + WebSocket, with seven intentional temporal defects and a test suite that proves
each one — the class of failure where the system is technically working and the tests still lie.

*One of five repositories on [what a green test run does not tell you](#part-of-a-series).*

| | |
| --- | --- |
| **Suite** | 27 tests across 9 files — one per defect class, plus stream delivery and index divergence |
| **Intentional defects** | 7 (`T-01`…`T-07`), catalogued in `docs/TEMPORAL_BUGS.md` |
| **Stack** | TypeScript (`strict`) · Express 5 · KafkaJS · Elasticsearch 8 · `ws` · Vitest |
| **Infrastructure** | Kafka + Zookeeper + Elasticsearch via `docker compose` |
| **Defects found** | 8 unplanted — 5 in the system, 3 in the tests — `docs/DEFECTS_FOUND.md` |
| **Runnable** | Yes — SUT included, `docker compose up` and `npm test` |

> **Unlike a test suite against a private SUT, this one you can run.** The system under test ships
> with the tests, so every claim below is reproducible on your machine — `npm run infra:up`,
> `npm run dev`, `npm test`.

![The dashboard measuring T-01: a direct lookup returns in 1ms while the same order takes 732ms to
become searchable](docs/dashboard.png)

The dashboard measures the hazards live rather than describing them. Above, `T-01`: the same order
is returned by a direct lookup in **1ms** and takes **732ms** to become searchable — four polls
before Elasticsearch publishes it. The event log records every step, and the order row shows the
full chain `pending → paid → reserved → confirmed`.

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

Order status flow: `pending → payment_pending → paid → reserved → confirmed`. Any transition may
arrive late or out of order — that is the point. (`shipped` exists in `OrderStatus` but nothing
sets it; the pipeline terminates at `confirmed`.)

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

## Beyond the seven

Two test files do not belong to any single defect — they check properties that cut across the whole
pipeline, and both came out of questions the planted defects raised.

**`websocket-delivery.test.ts` — the observer with no history.** Three views of an order already
have tests: the store, the index and the consumer. The fourth is the WebSocket broadcast, and it
behaves differently from the others: `broadcast()` writes to whoever is connected at that instant
and keeps no log. The tests assert that a live subscriber receives all three transitions in
pipeline order and none of them twice, and pin the absence of replay — a subscriber that connects
late sees an empty stream and cannot tell "this order had no transitions" from "I was not here for
them". Anything that needs current state has to ask the store, which is why the dashboard reads
`GET /orders/:id` rather than trusting the feed.

**`index-divergence.test.ts` — measuring the disagreement instead of asserting it away.** It drives
a batch of orders to completion, forces a refresh, and compares the two views. What it asserts are
the invariants that hold regardless of ordering: every order reaches `confirmed` in the store, every
order is present in the index, and a stale document holds a status the order genuinely passed
through — reordering can lose the latest write, it cannot invent a status. The divergence rate
itself is reported, not asserted, so the test stays green if someone ever adds the missing `await`
and the rate drops to zero.

`GET /kafka/lag` exists for the same reason. During a rebalancing window the API stays healthy and
orders stop moving; without lag a test can only wait for a status that will never arrive and call
the timeout a failure. With it, the backlog is a number that can be asserted while it is happening —
which is what `rebalancing.test.ts` now does.

---

## Defects found while building this

Seven defects here were planted. Eight more were not — they were found by running the suite against
live Kafka and Elasticsearch. Five were in the system, three were in the tests, and every one of
them was sitting behind a passing test run. The full register with evidence is in
[`docs/DEFECTS_FOUND.md`](docs/DEFECTS_FOUND.md); the two worth reading first:

**A replay that reported success and lost the event.** `POST /dlq/:id/replay` re-ran the payment
webhook instead of the inventory step that had actually failed. The order was already `paid`, so
the idempotency guard turned the replay into a no-op — and the endpoint still answered
`replayed: true` and deleted the DLQ entry. The work was never redone, the order stayed stuck
forever, and the only record that anything had failed was gone. Every signal a monitoring dashboard
would look at said recovery had succeeded.

**A test suite that was green because the machine was busy.** Three `T-04` tests waited for an order
to become searchable as `paid`. Measured, the pipeline moves `paid → confirmed` in about 200ms while
the ES refresh interval is 1000ms, so that document version never survives to a refresh boundary —
the state they waited for is not observable at all. They passed only under parallel load, when
contention slowed the pipeline enough for a refresh to catch it, and went red the moment execution
became serial and faster.

Fixing them surfaced the sharper version of `T-04`. `handleInventoryReserved()` fires an un-awaited
index write for `reserved` and then another for `confirmed`, and nothing orders the two. On a clean
index, of 20 orders driven to `confirmed`, **8 were still indexed as `reserved` five seconds later
with a refresh explicitly forced** — not lagging, finished and wrong, permanently. The index does
not merely trail the system of record; it can settle on a different answer and stay there. Numbers
in [`docs/MEASUREMENTS.md`](docs/MEASUREMENTS.md).

---

## Running it

Requires Node 20+ and Docker.

```bash
npm install
npm run infra:up                  # Kafka + Zookeeper + Elasticsearch
# wait for ES:
until curl -sf localhost:9200/_cluster/health | grep -qE '"status":"(yellow|green)"'; do sleep 2; done
npm run dev                       # API + WebSocket + relay + dashboard
npm test                          # vitest run
```

If Kafka exits on startup with `Timed out waiting for connection to Zookeeper`, the stack is
carrying stale Zookeeper state from an earlier session — the compose file declares no volumes, so
it lives in the container layer and `up -d` reuses it. Clear it and start clean:

```bash
npm run infra:reset               # docker compose down -v
npm run infra:up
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
const order = await post<Order>('/orders', payload)
const results = await get<Order[]>('/orders/search?status=pending')
expect(results.some(o => o.id === order.id)).toBe(true)

// Right — the wait is part of the assertion:
const order = await post<Order>('/orders', payload)
await pollUntil(
  async () => (await get<Order[]>('/orders/search?status=pending')).some(o => o.id === order.id),
  'order appears in ES search',
  { timeoutMs: config.elasticsearch.refreshDelay * 3 },
)
```

The suite runs **serially** (`fileParallelism: false` in `vitest.config.ts`), and that is a
correctness requirement rather than a speed setting. Every file talks to one SUT instance with one
consumer, one relay and one in-memory store, and several scenarios move that state process-wide:
`POST /kafka/pause` freezes the consumer for everything at once. Run in parallel and the side
effect lands in whichever file happens to be executing — `T-06` then finds an empty DLQ, because a
frozen consumer never reaches the code that was supposed to fail. The failure looks like a defect
in the system and is a defect in the test setup.

A timeout also has to be budgeted from the right quantity. A wait on the pipeline recovering after
a consumer resume is governed by `config.kafka.recoveryBudgetMs`, not by the Elasticsearch refresh
interval — sizing it from the refresh made the suite fail on consumer wake-up while reporting a
problem with Elasticsearch, which is a red run that points at the wrong component.

Every timeout in the suite comes from `src/config/env.ts` — `refreshDelay` for Elasticsearch,
`kafka.recoveryBudgetMs` for the pipeline, `storeSettleMs` for a read of the system of record. A
magic `3000` is a test that breaks when the environment changes, and worse, one that no longer says
what it is waiting for. Seven patterns, each with a wrong and a right example, are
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
  temporal/                 one file per defect class (T-01…T-07), plus
                            websocket-delivery and index-divergence
  challenge/                scratch space for find-the-bug mode

public/index.html           dashboard
scripts/                    challenge, challenge-reveal
docs/                       architecture, planted defects, found defects,
                            measurements, test patterns, portfolio narrative
```

---

## Documentation

- [Architecture](docs/ARCHITECTURE.md) — components, endpoints, status flow, configuration
- [Defect catalogue](docs/TEMPORAL_BUGS.md) — the seven planted defects, with wrong and right tests
- [Defects found](docs/DEFECTS_FOUND.md) — the eight unplanted ones, with the evidence that caught them
- [Measurements](docs/MEASUREMENTS.md) — what the timings actually are, measured not estimated
- [Testing patterns](docs/TESTING_PATTERNS.md) — seven patterns and the mistakes they replace
- [Portfolio narrative](docs/PORTFOLIO_NARRATIVE.md) — the story, and the questions it attracts

---

## Part of a series

Five repositories around one question: **what a green test run does not tell you.**

- [clinic-booking-api-tests](https://github.com/Ariless/clinic-booking-api-tests) — coverage you can audit: a requirements matrix, a defect register, and counts verified by CI so the README cannot drift from the code
- [clinic-mobile-tests](https://github.com/Ariless/clinic-mobile-tests) — the layer an API or a browser test cannot reach: permissions, Doze, offline transitions, deep links
- **temporal-failure-lab** — the system is working and the tests still lie: time, ordering and eventual consistency *(you are here)*
- [roguelike-engine](https://github.com/Ariless/roguelike-engine) — a deterministic rule engine as SUT: replayable runs, invariants and 16,000-seed regressions, where a change that did nothing looks exactly like a change that worked
- [silent-tests-lab](https://github.com/Ariless/silent-tests-lab) — tests that pass without asserting, text wrong for half the roster, and content nobody ever reaches
