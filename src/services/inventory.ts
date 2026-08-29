import { publishEvent } from '../kafka/producer.js'
import { config } from '../config/env.js'
import { challengeFaults } from '../challenge/faults.js'

// T-06: set this flag to make the next inventory reservation fail.
// Simulates a transient inventory service outage.
let failNextInventory = false

export function setFailNextInventory(): void {
  failNextInventory = true
}

// Simulates an external inventory service.
// On payment.confirmed, reserves stock and publishes inventory.reserved.
// T-06: if failNextInventory is true, throws before publishing — message goes to DLQ.
export async function simulateInventoryReservation(orderId: string): Promise<void> {
  // T-06 challenge fault: always fail; single-use flag preserved for non-challenge use
  if (challengeFaults.alwaysFailInventory || failNextInventory) {
    if (!challengeFaults.alwaysFailInventory) failNextInventory = false
    throw new Error('Inventory service temporarily unavailable')
  }

  // Simulate async inventory check (realistic network delay)
  await new Promise(r => setTimeout(r, 150))

  await publishEvent(
    config.topics.inventoryReserved,
    { orderId },
    'inventory.reserved',
    orderId,
  )
}
