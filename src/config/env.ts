// Central config — all temporal delays and thresholds here.
// Tests import these to know what to poll for and how long to wait.

export const config = {
  port: parseInt(process.env.PORT ?? '3001'),

  kafka: {
    brokers: [process.env.KAFKA_BROKER ?? 'localhost:9092'],
    clientId: 'temporal-failure-lab',
    groupId:  'order-processor',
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

  // Outbox relay — polls pending entries and publishes to Kafka
  outbox: {
    relayIntervalMs: parseInt(process.env.OUTBOX_RELAY_INTERVAL ?? '500'),
  },
}
