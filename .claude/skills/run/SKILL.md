---
name: run
description: Launch temporal-failure-lab SUT and verify it's working in the browser
triggers:
  - run the app
  - start the server
  - запустить и проверить в браузере
  - запустить сут
  - check the UI
---

# Skill: Run temporal-failure-lab

## Ports

| Service | Port |
|---------|------|
| API + UI dashboard | 3001 |
| WebSocket | 3002 |
| Kafka | 9092 |
| Elasticsearch | 9200 |

## Step 1 — Start Docker (Kafka + Elasticsearch)

```bash
cd "$(git rev-parse --show-toplevel)"
docker compose up -d
```

If Docker Desktop is not running, launch it first:

```bash
open -a Docker
# wait ~5s for daemon
docker compose up -d
```

Wait for Elasticsearch to be ready before starting the SUT:

```bash
until curl -sf http://localhost:9200/_cluster/health | grep -q '"status":"green"\|"status":"yellow"'; do sleep 2; done && echo "ES ready"
```

## Step 2 — Start the SUT

```bash
cd "$(git rev-parse --show-toplevel)"
npm run dev
```

Expected startup output:

```
Outbox relay started (interval: 500ms)
temporal-failure-lab listening on :3001
WebSocket on :3002
Outbox relay started (500ms interval)
```

Kafka consumer log lines are normal — ignore the `KAFKAJS_NO_PARTITIONER_WARNING` warning.

## Step 3 — Verify endpoints

```bash
curl http://localhost:3001/health
# → {"status":"ok"}

curl http://localhost:3001/outbox
# → {"relay":{"paused":false},"counts":{"total":0,...},...}

curl http://localhost:3001/dlq
# → {"counts":{"total":0},"entries":[]}

curl http://localhost:3001/kafka/status
# → {"consumer":{"paused":false,"status":"running"}}
```

UI: open `http://localhost:3001` in the browser.
Expected: dark dashboard, "WS Connected" green dot top-right, three tabs: Orders / Outbox / DLQ, two sidebars: Outbox Relay + Kafka Consumer.

## Step 4 — Verify UI in browser (Playwright)

```js
const { chromium } = require('playwright');  // uses roguelike-engine install
(async () => {
  const browser = await chromium.launch();
  const page = await browser.newPage({ viewport: { width: 1400, height: 900 } });
  await page.goto('http://localhost:3001');
  await page.waitForTimeout(1500);
  await page.screenshot({ path: '/tmp/tfl-ui.png' });

  const ws     = await page.locator('#wsLabel').textContent();
  const relay  = await page.locator('#relayBadge').textContent();
  const kafka  = await page.locator('#kafkaBadge').textContent();
  console.log('WS:', ws);      // → WS Connected
  console.log('Relay:', relay); // → running
  console.log('Kafka:', kafka); // → running
  await browser.close();
})();
```

Run with: `node -e "<paste script above>"`

## Smoke test — T-01 ES Gap

```js
await page.click('button:has-text("+ Create Order")');
await page.waitForTimeout(800);
await page.click('button:has-text("T-01")');
await page.waitForTimeout(4000);
const direct = await page.locator('#t01Direct').textContent();
const search = await page.locator('#t01Search').textContent();
const delta  = await page.locator('#t01Delta').textContent();
console.log('Direct:', direct); // → ✓ Xms
console.log('Search:', search); // → ✓ Xms (slower)
console.log('Delta:', delta);   // → ES lag: +Xms
```

## All scenarios

| Button | What it demos |
|--------|---------------|
| + Create Order | POST /orders |
| T-01 — ES Gap | direct lookup vs ES search timing |
| T-02 — Duplicate Webhook | idempotency guard |
| T-05 — Outbox: Relay Pause | outbox pending → auto-resume |
| T-06 — DLQ: Inventory Failure | consumer throws → DLQ → replay |
| T-07 — Rebalancing Window | consumer pause → pipeline frozen → resume |

## All API endpoints

```
GET  /health
POST /orders                        — create order (idempotent)
GET  /orders/:id                    — direct lookup (in-memory)
GET  /orders/search?status=X        — ES search (eventual consistency)
POST /webhooks/payment              — payment callback

GET  /outbox                        — outbox entries + relay status
GET  /outbox/pending
POST /outbox/pause
POST /outbox/resume
POST /outbox/relay                  — manual relay run

GET  /dlq                           — DLQ entries
POST /dlq/:id/replay                — replay one entry
DELETE /dlq/:id                     — discard entry
POST /dlq/test/fail-next-inventory  — arm T-06 failure

GET  /kafka/status                  — consumer running/rebalancing
POST /kafka/pause                   — simulate rebalancing window
POST /kafka/resume                  — simulate rebalancing complete
```

## Known behaviours

- `TimeoutNegativeWarning` on startup — harmless, Kafka internal timing
- ES refresh lag ~600–1000ms in practice (T-01 shows live)
- Relay starts "running"; T-05 pauses and auto-resumes after 4s
- T-06 arms one failure — only the next inventory call throws
- T-07 holds frozen for 3s then auto-resumes to show recovery
- WebSocket reconnects automatically every 3s if disconnected

## Stop

```bash
# Stop SUT: Ctrl+C in the terminal running npm run dev

# Stop infra:
cd "$(git rev-parse --show-toplevel)"
docker compose down
```
