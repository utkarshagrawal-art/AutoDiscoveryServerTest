package com.example.autodiscoveryservertest.data.entity

/**
 * Represents the lifecycle state of an outbox message.
 *
 * State transitions:
 *   PENDING -> SENDING -> SYNCED   (happy path)
 *   PENDING -> SENDING -> FAILED -> PENDING  (retry path)
 *
 * PENDING:           Written to local DB, waiting to be picked up by OutboxProcessor.
 * SENDING:           Currently being published to MQTT broker.
 * SYNCED:            Delivery confirmed (PUBACK for QoS 1, PUBCOMP for QoS 2, or app-level ACK).
 * FAILED:            Delivery attempt failed; will be retried with exponential backoff.
 */
enum class SyncStatus {
    PENDING,
    SENDING,
    SYNCED,
    FAILED
}
