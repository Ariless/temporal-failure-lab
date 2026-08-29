# Portfolio narrative

What this repository is for, in the form the questions usually arrive in.

---

## The two-minute version

Most test suites answer *what* a system returns. This one answers *when*, and *in what order* —
the class of failure where every endpoint returns 200, the logs are clean, and the data is wrong
anyway.

It is a deliberately broken e-commerce order pipeline: Express, Kafka, Elasticsearch, WebSocket,
an outbox and a dead letter queue. Seven temporal defects are planted in it, and 27 tests catch
them — one file per defect, plus two that cut across all of them: WebSocket delivery ordering, and
how often the search index ends up permanently disagreeing with the system of record. Unlike a suite pointed at a private system, this one ships with the system, so anyone can
run it in two commands.

The interesting part is not the seven planted defects. It is the eight found while making the
suite pass — five in the system, three in the tests — because those are the ones that were hiding
behind a green run.

---

## The story worth telling

Three T-04 tests had been passing. Then the suite was switched from parallel to serial execution
for an unrelated reason, and all three failed.

Measuring the pipeline explained it. An order moves `paid → confirmed` in about 200ms, while the
Elasticsearch refresh interval is 1000ms. The document version carrying the intermediate `paid`
status lives 200ms and is overwritten before any refresh can publish it — so the state those tests
waited for **is never observable through search at all**. Sampled every 200ms for five seconds, the
search returned it on zero of 25 samples.

They had only ever passed because running in parallel slowed the pipeline down enough for a refresh
to catch the intermediate state. The tests were green because the machine was busy, and went red
because it got faster.

That is the whole thesis of the project in one incident: a temporal test can be wrong in a way that
looks like it is working, and the thing that exposes it is not a better assertion — it is measuring
the system instead of assuming it.

---

## The finding that has the most weight

Fixing those tests surfaced something bigger. `handleInventoryReserved()` sets `reserved`, then
immediately `confirmed`, firing an un-awaited index write for each. Nothing orders the two writes.

Measured on a clean index — 20 orders driven to `confirmed`, checked five seconds after they had
all settled, with an explicit refresh forced — **8 of 20 were still indexed as `reserved`.** Not
lagging. Finished, and wrong, permanently, because there is no later write coming.

The project documentation had described this defect as "the index lags". It lags, and separately it
can settle on the wrong answer forever. A dashboard built on that index would show two in five
completed orders as still reserving stock, and nothing anywhere would report an error.

---

## Questions this tends to attract

**Why not just add `refresh=true` and make the flakiness go away?**
Because production systems do not have that option at scale, and the refresh is the behaviour under
test. Forcing it removes the hazard rather than covering it. `forceRefresh()` exists for tests that
are exercising something else.

**Isn't `fileParallelism: false` just hiding a problem?**
It is stating one. Every file talks to one SUT process with one consumer and one relay, and
`POST /kafka/pause` freezes that consumer for everything at once — a T-07 scenario running beside
T-06 leaves the DLQ empty, because a frozen consumer never reaches the code that fails. Serial
execution is a correctness requirement given shared global state. The alternative is per-test
isolation of the whole pipeline, which is a different and much larger project.

**How do you tell a real failure from a flake here?**
By what the timeout is budgeted from. A wait on Elasticsearch is budgeted from the refresh
interval; a wait on the pipeline recovering after a consumer resume is budgeted from
`config.kafka.recoveryBudgetMs`, because that is governed by consumer wake-up — measured at about
two seconds, and variable. Sizing the second from the first produces a red suite that reports a
problem with the wrong component.

**What was the hardest defect to find?**
The DLQ replay. It answered `replayed: true`, removed the entry from the queue, and never redid the
work — the order stayed stuck forever and the only record that anything had failed was gone. Every
signal a monitoring dashboard would look at said recovery had succeeded.

**Did you break anything yourself?**
Yes, and it is in the register as D-08. While fixing the unobservable-state problem I added an
assertion that the document is *not* yet searchable immediately after a status change — which is
the same class of mistake, and the suite caught it on the second run.

---

## What to show, in order

1. `docs/MEASUREMENTS.md` — the numbers, including the 8-of-20 divergence
2. `docs/DEFECTS_FOUND.md` — five defects in the system, three in the tests
3. `tests/temporal/fire-and-forget.test.ts` — the file the story happened in
4. The dashboard at `localhost:3001`, where T-01's gap is visible live
