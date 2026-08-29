# Temporal Failure Lab — Каталог временных багов

Каждый баг в этом SUT — это класс проблем который встречается в production-системах. Тест который не учитывает временную природу системы будет флейкить или давать ложные результаты.

---

## T-01 — Elasticsearch Refresh Delay

**Что происходит:** после `POST /orders` заказ доступен по `GET /orders/:id` немедленно (in-memory), но `GET /orders/search?status=pending` вернёт пустой результат пока ES не выполнит refresh (по умолчанию ~1 секунда).

**Неправильный тест:**
```ts
await post('/orders', payload)
const results = await get('/orders/search?status=pending')
expect(results).toHaveLength(1)  // может упасть
```

**Правильный тест:** poll до появления документа в ES с таймаутом из `config.elasticsearch.refreshDelay`.

**Где в коде:** `src/elastic/client.ts` — `indexOrder()` не форсирует `refresh=true`. Намеренно.

**Реальный аналог:** любая система с CDC (Change Data Capture), search index (Solr, OpenSearch), read replica.

---

## T-02 — Duplicate Payment Webhook

**Что происходит:** payment gateway повторяет webhook при таймаутах сети. Тот же `idempotencyKey` приходит 2–3 раза.

**Без защиты:** `handlePaymentWebhook()` вызывается дважды → два `payment.confirmed` события в Kafka → инвентарь резервируется дважды → заказ переходит в `confirmed` дважды.

**Защита в коде:** проверка `order.status === 'paid'` в начале `handlePaymentWebhook()`. Если убрать — воспроизводится баг.

**Тест:** `tests/temporal/webhook-idempotency.test.ts` — отправляет webhook дважды, проверяет что статус не скакнул выше `confirmed`.

**Реальный аналог:** Stripe webhooks, любой payment processor с retry logic.

---

## T-03 — Race Condition: Inventory Before Payment

**Что происходит:** `inventory.reserved` событие может прийти до `payment.confirmed` если consumer lag разный у разных consumer groups.

**Защита в коде:** `handleInventoryReserved()` проверяет `order.status !== 'paid'` и возвращает без действий если оплата ещё не подтверждена.

**Без защиты:** заказ перейдёт в `reserved` минуя `paid` → инвариант порядка статусов нарушен.

**Тест:** нужно контролировать порядок вызовов напрямую через unit-тест сервиса.

**Реальный аналог:** микросервисная архитектура где несколько сервисов слушают одни события.

---

## T-04 — Kafka Consumer Lag

**Что происходит:** `indexOrder()` в `updateOrderStatus()` намеренно вызывается без `await` (строка 71 в `routes/orders.ts`). ES-индекс обновляется с задержкой после каждого изменения статуса.

**Симптом:** `GET /orders/search?status=paid` не находит заказ сразу после перехода в `paid`.

**Реальный аналог:** любой async write path — fire-and-forget уведомления, async audit log.

---

## T-05 — Outbox Relay: At-Least-Once Delivery

**Что происходит:** `order.created` событие пишется в outbox вместо прямого Kafka publish. Relay (запускается каждые 500ms) читает pending записи, публикует в Kafka, помечает sent. Publish и markSent **не атомарны** — если relay падает между ними, запись остаётся pending и публикуется снова при следующем запуске.

**Без защиты:** дубль `order.created` в Kafka → consumer обработает заказ дважды.

**Намеренная проблема в коде:**
```ts
await publishEvent(...)   // если после этой строки relay падает —
markSent(entry.id)        // эта строка не выполняется → дубль при следующем запуске
```

**Тест:** `tests/temporal/outbox.test.ts` — pause relay → create order → verify stuck in outbox → resume → verify sent. T-05 сценарий задокументирован как контракт: at-least-once, consumers must be idempotent.

**Реальный аналог:** любой outbox без distributed lock или exactly-once Kafka producer semantics — Debezium CDC, Transactional Outbox pattern в микросервисах.

---

## T-06 — Dead Letter Queue: Consumer Failure Is Silent

**Что происходит:** Kafka consumer бросает ошибку при обработке `payment.confirmed` → inventory reservation не запускается → `inventory.reserved` никогда не публикуется → заказ навсегда застревает в `paid`. Система выглядит здоровой: GET /orders/:id возвращает 200, API работает, никаких ошибок в логах для пользователя.

**Без DLQ:** ошибка глотается, сообщение дропается, заказ stuck.

**С DLQ:** ошибка поймана → запись в DLQ → inspectable через `GET /dlq` → replayable через `POST /dlq/:id/replay`.

**Как воспроизвести:**
```ts
// Arm failure
await post('/dlq/test/fail-next-inventory', {})

// Create and pay order — inventory consumer will throw
const order = await createOrder()
await payOrder(order)

// Order stuck at 'paid' indefinitely
const stuck = await get(`/orders/${order.id}`)
expect(stuck.status).toBe('paid')

// DLQ has the entry
const dlq = await get('/dlq')
const entry = dlq.entries.find(e => e.payload?.orderId === order.id)
expect(entry.error).toContain('Inventory service temporarily unavailable')

// Replay → order completes
await post(`/dlq/${entry.id}/replay`, {})
await pollUntil(
  async () => (await get(`/orders/${order.id}`)).status === 'confirmed',
  'order reaches confirmed after replay'
)
```

**Реальный аналог:** любой async consumer без proper DLQ — SQS без DLQ, Kafka без error topic, RabbitMQ без dead letter exchange.

---

## T-07 — Consumer Group Rebalancing Window

**Что происходит:** при реальном rebalancing (новый consumer присоединяется или отключается) Kafka останавливает весь consumer group на 5–30 секунд. Во время этого окна сообщения накапливаются в топике, но не обрабатываются. Ордера зависают в текущем статусе без каких-либо ошибок.

**Симуляция:** `POST /kafka/pause` / `POST /kafka/resume` — эквивалент `consumer.pause()` / `consumer.resume()` в KafkaJS. Воспроизводит окно rebalancing без нескольких процессов.

**Симптом:** ордер оплачен (статус `paid`), API здоров, никаких ошибок — но к `confirmed` не двигается. `GET /kafka/status` показывает `status: "rebalancing"`.

**Тест:** `tests/temporal/rebalancing.test.ts`
- Пауза → оплата → ордер stuck → resume → pipeline восстанавливается
- Несколько ордеров в очереди → все обработаны после resume

**Реальный аналог:** деплой нового инстанса consumer-сервиса, краш consumer-пода в Kubernetes, network partition между consumer и Kafka.

---

## Паттерны тестирования temporal систем

| Паттерн | Когда использовать |
|---------|-------------------|
| `pollUntil()` | ES поиск, Kafka consumer, WebSocket delivery |
| `pollFor()` | когда нужно значение, не только boolean |
| Idempotency check | отправить запрос дважды, проверить что эффект один |
| Out-of-order injection | вызвать обработчики не в том порядке напрямую |
| Delay assertion | `expect(timestamp_b).toBeGreaterThan(timestamp_a)` |

Все polling helpers — `tests/helpers/poll.ts`.
