import { Client } from '@elastic/elasticsearch'
import { config } from '../config/env.js'
import { Order } from '../types.js'

const client = new Client({ node: config.elasticsearch.node })

export const INDEX = 'orders'

export async function indexOrder(order: Order): Promise<void> {
  await client.index({
    index: INDEX,
    id:    order.id,
    document: order,
    // Note: document is NOT immediately searchable after this call.
    // Elasticsearch has a refresh delay (~1s by default).
    // Tests MUST poll, not assert immediately after indexing.
  })
}

export async function searchOrdersByStatus(status: string): Promise<Order[]> {
  const result = await client.search<Order>({
    index: INDEX,
    query: { match: { status } },
    // Explicit size: Elasticsearch defaults to 10 hits and truncates silently.
    // Without this, a caller looking for one specific order stops finding it as
    // soon as more than ten share the status — and the response gives no hint
    // that anything was dropped. Not a temporal defect; just a wrong default.
    size: 1000,
  })
  return result.hits.hits.map(h => h._source as Order)
}

export async function getOrderById(id: string): Promise<Order | null> {
  try {
    const result = await client.get<Order>({ index: INDEX, id })
    return result._source ?? null
  } catch {
    return null
  }
}

export async function forceRefresh(): Promise<void> {
  // Immediately makes all pending writes searchable.
  // Use in tests to skip refresh delay when testing OTHER behaviours.
  // Do NOT use in tests that specifically test the refresh delay itself.
  await client.indices.refresh({ index: INDEX })
}

export async function deleteIndex(): Promise<void> {
  try {
    await client.indices.delete({ index: INDEX })
  } catch { /* index may not exist */ }
}

export { client as esClient }
