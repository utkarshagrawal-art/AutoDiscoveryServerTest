package com.example.autodiscoveryservertest.mqtt

/**
 * Centralised MQTT topic naming for the POS system.
 *
 * Topic hierarchy:
 * ```
 *   pos/{storeId}/orders/{deviceId}        — New/updated orders from a device
 *   pos/{storeId}/orders/+                 — Subscribe to all devices' orders
 *   pos/{storeId}/inventory/{deviceId}     — Inventory changes from a device
 *   pos/{storeId}/inventory/+              — Subscribe to all inventory changes
 *   pos/{storeId}/ack/{deviceId}           — Application-level ACK channel
 *   pos/{storeId}/heartbeat/{deviceId}     — Heartbeat / presence
 *   pos/{storeId}/config                   — Broadcast config to all devices
 * ```
 *
 * ACL mapping (enforced on the broker):
 *   - Each device can PUBLISH to `pos/{storeId}/+/{ownDeviceId}`
 *   - Each device can SUBSCRIBE to `pos/{storeId}/+/+` and `pos/{storeId}/config`
 *   - The server/back-office can publish to `pos/{storeId}/ack/{deviceId}`
 */
class TopicManager(private val config: MqttConfig) {

    private val root = "pos/${config.storeId}"

    // ── Publish topics (this device → broker) ───────────────────────────

    fun ordersTopic(): String = "$root/orders/${config.deviceId}"
    fun inventoryTopic(): String = "$root/inventory/${config.deviceId}"
    fun heartbeatTopic(): String = "$root/heartbeat/${config.deviceId}"

    // ── Subscribe topics (broker → this device) ─────────────────────────

    /** Receive orders from ALL devices in this store. */
    fun ordersWildcard(): String = "$root/orders/+"

    /** Receive inventory updates from ALL devices. */
    fun inventoryWildcard(): String = "$root/inventory/+"

    /** Receive application-level ACKs addressed to this device. */
    fun ackTopic(): String = "$root/ack/${config.deviceId}"

    /** Receive broadcast configuration changes. */
    fun configTopic(): String = "$root/config"

    /** Receive heartbeats from all devices (for presence tracking). */
    fun heartbeatWildcard(): String = "$root/heartbeat/+"

    /**
     * Returns the full set of topics this device should subscribe to,
     * each paired with its QoS level.
     *
     * QoS rationale:
     *   - Orders / inventory: QoS 2 (exactly-once) — financial data, no duplicates.
     *   - ACKs:               QoS 1 (at-least-once) — idempotent by design.
     *   - Config:             QoS 1 — idempotent (last config wins).
     *   - Heartbeat:          QoS 0 (fire-and-forget) — best effort is fine.
     */
    fun getSubscriptionTopics(): List<Pair<String, Int>> = listOf(
        ordersWildcard() to 2,
        inventoryWildcard() to 2,
        ackTopic() to 1,
        configTopic() to 1,
        heartbeatWildcard() to 0
    )

    /**
     * Extracts the deviceId from an incoming topic string.
     * Returns null if the topic doesn't follow the expected format.
     */
    fun extractDeviceId(topic: String): String? {
        val parts = topic.split("/")
        // Expected: pos / storeId / category / deviceId
        return if (parts.size >= 4) parts[3] else null
    }

    /**
     * Extracts the category (orders, inventory, ack, etc.) from a topic.
     */
    fun extractCategory(topic: String): String? {
        val parts = topic.split("/")
        return if (parts.size >= 3) parts[2] else null
    }
}
