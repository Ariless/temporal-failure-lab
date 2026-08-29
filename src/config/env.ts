// Central config — all temporal delays and thresholds here.
// Tests import these to know what to poll for and how long to wait.

export const config = {
  port: parseInt(process.env.PORT ?? '3001'),

  kafka: {
    brokers: [process.env.KAFKA_BROKER ?? 'localhost:9092'],
    clientId: 'temporal-failure-lab',
    groupId:  'order-processor',
    // How long a paused consumer may take to resume and drain its backlog.
    // Real rebalancing windows run 5-30s (T-07); measured here at roughly 2s
    // and variable. Tests waiting on the pipeline budget from this, never from
    // the Elasticsearch refresh interval — those measure different things.
    recoveryBudgetMs: parseInt(process.env.KAFKA_RECOVERY_BUDGET ?? '20000'),
  },

  elasticsearch: {
    node: process.env.ES_NODE ?? 'http://localhost:9200',
    // How long after indexing before a document is searchable.
    // Tests must poll, not assert immediately.
    refreshDelay: parseInt(process.env.ES_REFRESH_DELAY ?? '1000'),
  },

  topics: {
    orderCreated:      'order.created',
    paymentConfirmed:  'payment.confirmed',
    inventoryReserved: 'inventory.reserved',
    statusChanged:     'order.status.changed',
    dlq:               'order.dlq',
  },

  // Webhook retry config — payment gateway retries 3 times with 500ms delay
  webhook: {
    maxRetries:   parseInt(process.env.WEBHOOK_MAX_RETRIES ?? '3'),
    retryDelayMs: parseInt(process.env.WEBHOOK_RETRY_DELAY ?? '500'),
  },

  // Circuit breaker for Kafka publishing
  circuitBreaker: {
    threshold:    parseInt(process.env.CB_THRESHOLD ?? '3'),
    recoveryMs:   parseInt(process.env.CB_RECOVERY_MS ?? '5000'),
  },

  // How long to allow for a status to become visible in the in-memory store.
  // That read is effectively immediate; this is a guard against a wedged
  // pipeline, not a wait on eventual consistency.
  storeSettleMs: parseInt(process.env.STORE_SETTLE_MS ?? '5000'),

  // Outbox relay — polls pending entries and publishes to Kafka
  outbox: {
    relayIntervalMs: parseInt(process.env.OUTBOX_RELAY_INTERVAL ?? '500'),
  },
}
