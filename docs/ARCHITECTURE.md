# Temporal Failure Lab — Architecture

SUT для тестирования temporal uncertainty: ситуации когда система технически работает, но порядок и время событий создают ложные сигналы.

## Обзор системы

E-commerce order processing pipeline. Каждый заказ проходит через цепочку асинхронных событий:

```
POST /orders
    │
    ├── in-memory store (немедленно)
    ├── Elasticsearch index (с задержкой refresh)
    └── Kafka: order.created
              │
              └── payment gateway webhook
                        │
                        ├── POST /webhooks/payment (может прийти 2–3 раза)
                        └── Kafka: payment.confirmed
                                    │
                                    └── inventory service
                                                │
                                                ├── Kafka: inventory.reserved
                                                └── WebSocket broadcast
```

## Компоненты

| Компонент | Порт | Роль |
|-----------|------|------|
| Express API | 3001 | REST эндпоинты |
| WebSocket | 3002 | real-time статус-изменения |
| Kafka | 9092 | async event bus |
| Zookeeper | 2181 | Kafka coordination |
| Elasticsearch | 9200 | поиск заказов |
| Outbox store | in-memory | буфер событий до Kafka |
| Outbox relay | setInterval | публикует pending записи в Kafka |
| DLQ store | in-memory | захватывает failed consumer messages |
| Inventory simulator | service | после payment.confirmed публикует inventory.reserved |

## API эндпоинты

```
POST   /orders               — создать заказ (идемпотентный по idempotencyKey)
GET    /orders/:id           — прямой lookup (in-memory, немедленно)
GET    /orders/search        — поиск по статусу (ES, eventual consistency)
POST   /webhooks/payment     — payment gateway callback
GET    /health               — healthcheck

GET    /outbox               — все записи outbox + relay status + counts
GET    /outbox/pending       — только pending записи
POST   /outbox/pause         — остановить relay (события накапливаются)
POST   /outbox/resume        — возобновить relay
POST   /outbox/relay         — вручную запустить один relay run (для тестов и демо)

GET    /dlq                  — все DLQ записи + counts
POST   /dlq/:id/replay       — переиграть одну запись (re-run consumer handler)
DELETE /dlq/:id              — выбросить запись
POST   /dlq/test/fail-next-inventory — следующий вызов inventory simulator бросит ошибку

GET    /kafka/status             — состояние consumer (running / rebalancing)
GET    /kafka/lag                — отставание по каждому топику: lag, logEndOffset,
                                   committedOffset. Во время rebalancing window API
                                   здоров и заказы не двигаются — это единственное
                                   число, которое говорит об этом прямо
POST   /kafka/pause              — симулировать rebalancing window
POST   /kafka/resume             — симулировать завершение rebalancing
```

## Порядок статусов заказа

```
pending → payment_pending → paid → reserved → confirmed → shipped
                                                        ↘
                         failed (при ошибке оплаты)    cancelled
```

Каждый переход может прийти не в том порядке — это намеренно.

## Конфигурация (`src/config/env.ts`)

Все таймауты и задержки вынесены в одно место. Тесты должны импортировать `config` чтобы знать сколько ждать, а не хардкодить числа.

| Переменная | Дефолт | Что контролирует |
|------------|--------|-----------------|
| `ES_REFRESH_DELAY` | 1000ms | задержка до поиска в ES |
| `WEBHOOK_MAX_RETRIES` | 3 | сколько раз повторяется webhook |
| `WEBHOOK_RETRY_DELAY` | 500ms | интервал между повторами |
| `CB_RECOVERY_MS` | 5000ms | восстановление circuit breaker |

## Implementation notes

Два реальных бага найдены и исправлены при разработке (2026-06-01). Не путать с намеренными T-01..T-04.

**Express route shadowing** — `GET /orders/search` был определён после `GET /orders/:id`. Express матчил `search` как id-параметр и возвращал 404. Фикс: `/search` перемещён выше `/:id`. Правило: конкретные роуты всегда до параметрических.

**Kafka consumer dead handler** — `startConsumer()` принимал `defaultHandler` как fallback, но `eachMessage` делал ранний `return` если нет зарегистрированного handler через `registerHandler()`, не доходя до fallback. Весь Kafka-трафик тихо дропался. Фикс: `handlers.get(topic) ?? defaultHandler` вместо двухшагового lookup.
