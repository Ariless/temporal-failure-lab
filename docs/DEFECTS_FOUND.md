# Defects found

Seven defects in this repository were planted on purpose and are catalogued in
[`TEMPORAL_BUGS.md`](TEMPORAL_BUGS.md). The ones below were not planted. They were found by running
the suite against live Kafka and Elasticsearch, and each is recorded with the evidence that
identified it.

Six of the seven are the kind a green test run hides rather than reveals. Three of them were
defects in the tests, not in the system — which is the failure mode this project exists to teach.

---

## In the system

### D-01 — Express route shadowing

`GET /orders/search` was unreachable: `/search` was declared after `/:id`, so the parameterised
route matched first and looked up an order whose id was the literal string `search`.

**Signal:** a 404 from an endpoint that exists.
**Fix:** specific routes before parameterised ones — `src/routes/orders.ts:55` now precedes `:62`.

### D-02 — Dead consumer handler

An early `return` meant the registry's `defaultHandler` was never reached, so a message on a topic
with no registered handler vanished without a log line.

**Signal:** none. That was the problem.
**Fix:** `handlers.get(topic) ?? defaultHandler` — `src/kafka/consumer.ts:48`.

### D-03 — Silent search truncation

`searchOrdersByStatus()` called `client.search` with no `size`. Elasticsearch defaults to ten hits
and truncates without saying so, so a caller looking for one specific order stopped finding it as
soon as eleven shared a status. The response gives no indication that anything was dropped.

**Signal:** tests that had passed for weeks began timing out once the index held more than ten
orders per status — a data-volume dependency that looks exactly like a timing problem.
**Fix:** explicit `size` — `src/elastic/client.ts`.

### D-04 — Replay that reports success and loses the event

`POST /dlq/:id/replay` re-ran the payment webhook for a `payment.confirmed` entry. But the consumer
had not failed on the webhook — it failed reserving inventory, one step later. By replay time the
order was already `paid`, so the idempotency guard in `handlePaymentWebhook()` returned
immediately. The endpoint then answered `replayed: true` and deleted the DLQ entry.

The work was never redone. The order stayed at `paid` forever, and the only record that anything
had failed was gone.

**Signal:** every observable said recovery succeeded. The order status said otherwise, and only if
you went looking for it.
**Fix:** replay the step that actually failed, mirroring the consumer in `app.ts` —
`src/routes/dlq.ts`.

### D-05 — No graceful shutdown, so the next run looked frozen

Nothing disconnected the Kafka consumer on `SIGTERM`/`SIGINT`. Killing the SUT left a dead member
in the `order-processor` group until the session timeout expired, and the next start spent that
window rebalancing and consuming nothing.

**Signal:** a test waiting on the pipeline timed out at 20,000ms with the API healthy and no errors
anywhere — indistinguishable from T-07, and caused entirely by the previous run failing to hang up.
This one is easy to misdiagnose as a broker problem or to bury under a longer timeout.
**Fix:** signal handlers calling `disconnectConsumer()` and `disconnectProducer()` — `src/app.ts`.

---

## In the tests

### D-06 — The suite ran in parallel against one stateful SUT

Vitest parallelises by file. Every file talks to the same SUT process, with one consumer, one relay
and one in-memory store. `POST /kafka/pause` (T-07) freezes that consumer for everything at once,
so a T-07 scenario running alongside T-06 left the DLQ empty: a frozen consumer never reaches the
code that was supposed to fail.

**Signal:** `expected 0 to be greater than 0` in the DLQ tests, with timings showing the T-07
"pipeline frozen" assertion running directly on top of them. It reads as a defect in the system and
is a defect in the harness.
**Fix:** `fileParallelism: false` in `vitest.config.ts`. Serial execution is a correctness
requirement here, not a speed setting.

### D-07 — T-04 asserted a state that is never observable

The three T-04 tests waited for an order to become searchable as `paid`. Measured, the pipeline
moves `paid → confirmed` in about 200ms while the ES refresh interval is 1000ms, so that document
version never survives to a refresh boundary. No amount of polling can find it.

The tests passed only under parallel load, when contention slowed the pipeline enough for a refresh
to catch the intermediate state. **Green because the machine was busy, red because it got faster.**

**Fix:** pause the consumer so the order stays at `paid` while the lag is measured; assert the
terminal state against the authoritative read rather than against search, because unordered writes
mean the index may never agree (see [`MEASUREMENTS.md`](MEASUREMENTS.md)).

### D-08 — A racy assertion introduced while fixing D-07

Rewriting T-04 introduced `expect(inEsImmediately).toBe(false)` — an assertion that the document is
*not* yet searchable immediately after the status change. Whether that read lands before or after
the next refresh is timing, and the suite failed on it with `expected true to be false` on the
second run.

The correct treatment is the one the original author had used: record the immediate read, assert on
the gap. Worth keeping in the record — the mistake this repository teaches is easy to make while
fixing an instance of it.

---

## Summary

| ID | Where | Class |
| --- | --- | --- |
| D-01 | `routes/orders.ts` | Routing order |
| D-02 | `kafka/consumer.ts` | Silent message loss |
| D-03 | `elastic/client.ts` | Silent truncation, data-volume dependent |
| D-04 | `routes/dlq.ts` | False recovery, event loss |
| D-05 | `app.ts` | Lifecycle, mimics T-07 |
| D-06 | `vitest.config.ts` | Shared-state test confound |
| D-07 | `fire-and-forget.test.ts` | Assertion on unobservable state |
| D-08 | `fire-and-forget.test.ts` | Racy assertion |
