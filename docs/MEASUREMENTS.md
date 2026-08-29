# Measurements

Every number here was measured on this machine against live Kafka and Elasticsearch, not estimated.
Where a measurement contradicted an assumption, the assumption is recorded too — the gap between
the two is usually the interesting part.

Environment: Apple Silicon, Docker Desktop, `confluentinc/cp-kafka:7.6.0`,
`elasticsearch:8.13.0` single node, `ES_REFRESH_DELAY=1000`.

---

## The write path: memory versus search

`updateOrderStatus()` writes to the in-memory store and fires `indexOrder()` without awaiting it
(T-04). Measured across three consecutive suite runs, from the moment the payment webhook is
accepted:

| Run | Status visible in store | Same status searchable in ES | Gap |
| --- | --- | --- | --- |
| 1 | 1ms | 669ms | +668ms |
| 2 | 6ms | 284ms | +278ms |
| 3 | 2ms | 88ms | +86ms |

The store is authoritative in single-digit milliseconds. The index trails by anything from tens of
milliseconds to most of a second, with no upper bound the caller can rely on. In run 3 the document
was already searchable on the first check; in runs 1 and 2 it was not. A test that asserts on
either outcome is asserting on which side of a refresh boundary it happened to land.

---

## The finding that matters: the index does not merely lag, it diverges

`handleInventoryReserved()` moves an order to `reserved` and then immediately to `confirmed`,
firing an un-awaited `indexOrder()` for each. Nothing orders those two writes. When the `reserved`
write lands second, the index keeps the earlier status — permanently.

Controlled measurement, clean index, 20 orders driven to `confirmed`, checked five seconds after
every order had settled in the store, with an explicit `POST /orders/_refresh` forced first:

| Outcome | Orders |
| --- | --- |
| Index agrees with the store (`confirmed`) | 12 |
| Index permanently stale (`reserved`) | **8** |
| Missing from the index | 0 |

**40% of completed orders left the search index disagreeing with the system of record.** Not for a
second — indefinitely. Waiting longer does not help, because there is no later write coming.

`tests/temporal/index-divergence.test.ts` now measures this on every run rather than leaving it as
a one-off finding. Over 12 orders per run, three consecutive runs reported:

| Run | Index agrees | Index stale | Rate |
| --- | --- | --- | --- |
| 1 | 9 | 3 | 25% |
| 2 | 6 | 6 | 50% |
| 3 | 4 | 8 | 67% |

The rate swings with how the two writes happen to interleave. That it is a large fraction rather
than an edge case does not — across every measurement taken, between a quarter and two thirds of
completed orders ended up misrepresented in the index.

This is worth stating precisely because it is easy to describe T-04 as "the index lags". It does
lag, and separately it can settle on the wrong answer forever. A dashboard built on that index
would show two in five completed orders as still reserving stock.

An earlier draft of this document claimed "roughly half" from a mis-read aggregation over an
analysed text field. The controlled run above replaced the guess.

---

## Pipeline transit versus refresh interval

Left to run, an order moves through the pipeline far faster than Elasticsearch refreshes:

| Point | Time after payment webhook |
| --- | --- |
| Store shows `paid` | ~200ms |
| Store shows `confirmed` | ~400ms |
| ES refresh interval | 1000ms |

The consequence is structural: **the intermediate `paid` status is never observable through
search.** The document version carrying it lives about 200ms and is overwritten before any refresh
can publish it. Polling cannot fix this — there is nothing to wait for.

Sampled every 200ms for five seconds after payment, `search?status=paid` returned the order on
zero of 25 samples, while the document itself was visible as `paid` at 200ms and `confirmed` from
400ms onward.

Tests that need to observe an intermediate status must stop the pipeline first
(`POST /kafka/pause`), which is what `fire-and-forget.test.ts` now does.

---

## Consumer recovery after a pause

`POST /kafka/resume` does not restore processing immediately.

| Measurement | Value |
| --- | --- |
| Resume → order reaches `confirmed` in store | ~2,035ms |
| Resume → same status searchable in ES | ~2,269ms |
| Order still `paid` at | 2,400ms after resume |

So a wait on the pipeline recovering is governed by consumer wake-up, not by the ES refresh
interval. Budgeting it from `refreshDelay` (1s) times out on the wrong component and reports an
Elasticsearch problem that does not exist. `config.kafka.recoveryBudgetMs` exists for this.

---

## What a stale broker costs

Starting the stack over containers that had been left from an earlier session:

| Step | Fresh stack | Stale stack |
| --- | --- | --- |
| Kafka ready | 1s | never — exited with code 1 after 40s |

Zookeeper came up carrying an old snapshot (`153 txns loaded`) and threw a `NullPointerException`
closing a connection; Kafka gave up with `Timed out waiting for connection to Zookeeper`. The
compose file declares no volumes, so the state lived in the container layer and `up -d` reused it.
`docker compose down -v` fixed it, hence `npm run infra:reset`.

Separately, killing the SUT without leaving the consumer group left a dead member behind for the
session timeout. The next start spent that window rebalancing and consuming nothing, and a test
waiting on the pipeline timed out at 20,000ms — a frozen pipeline indistinguishable from T-07,
caused entirely by the previous run failing to hang up. Graceful shutdown in `src/app.ts` closes
this.

---

## Suite

| | |
| --- | --- |
| Tests | 27 across 9 files |
| Runtime | 28–30s against live infrastructure |
| Execution | serial (`fileParallelism: false`) — see `docs/DEFECTS_FOUND.md` |
| Stability | three consecutive runs, all green, on an index already holding 200+ documents |
