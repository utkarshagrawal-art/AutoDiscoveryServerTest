package com.example.autodiscoveryservertest.data.repository

import com.example.autodiscoveryservertest.data.dao.OutboxDao
import com.example.autodiscoveryservertest.data.entity.OutboxMessage
import com.example.autodiscoveryservertest.data.entity.SyncStatus
import kotlinx.coroutines.flow.Flow
import java.util.UUID

/**
 * Abstraction over [OutboxDao] that enforces the write-first outbox pattern.
 *
 * Usage:
 *   1. Call [enqueue] — data is persisted immediately as PENDING.
 *   2. OutboxProcessor picks it up and publishes via MQTT.
 *   3. On delivery confirmation, [markSynced] is called.
 *   4. Old synced rows are periodically purged by [purgeOlderThan].
 */
class OutboxRepository(private val dao: OutboxDao) {

    /** Persist a new message in PENDING state. Returns the generated message ID. */
    suspend fun enqueue(
        topic: String,
        payload: String,
        qos: Int = 1,
        retain: Boolean = false
    ): String {
        val messageId = UUID.randomUUID().toString()
        val message = OutboxMessage(
            messageId = messageId,
            topic = topic,
            payload = payload,
            qos = qos,
            retainFlag = retain,
            status = SyncStatus.PENDING
        )
        dao.insert(message)
        return messageId
    }

    /** Fetch up to [limit] messages that are ready for (re)transmission. */
    suspend fun getPendingMessages(limit: Int = 50): List<OutboxMessage> {
        return dao.getByStatuses(
            statuses = listOf(SyncStatus.PENDING, SyncStatus.FAILED),
            limit = limit
        )
    }

    suspend fun markSending(messageId: String) {
        dao.updateStatus(messageId, SyncStatus.SENDING, System.currentTimeMillis())
    }

    suspend fun markSynced(messageId: String) {
        dao.markAcked(messageId, SyncStatus.SYNCED, System.currentTimeMillis())
    }

    suspend fun markFailed(messageId: String) {
        dao.updateStatus(messageId, SyncStatus.FAILED, System.currentTimeMillis())
    }

    /** Observable count of all unsynchronized messages. */
    fun pendingCount(): Flow<Int> {
        return dao.countByStatuses(
            listOf(SyncStatus.PENDING, SyncStatus.SENDING, SyncStatus.FAILED)
        )
    }

    /** Observable count of successfully synced messages. */
    fun syncedCount(): Flow<Int> {
        return dao.countSynced(SyncStatus.SYNCED)
    }

    /**
     * On app startup, any messages left in SENDING state from a previous crash
     * are reset to PENDING so they get retried.
     */
    suspend fun resetStaleInFlight() {
        dao.resetStaleInFlight()
    }

    /** Remove synced messages older than [maxAgeMs] to prevent unbounded DB growth. */
    suspend fun purgeOlderThan(maxAgeMs: Long = 7 * 24 * 60 * 60 * 1000L) {
        val cutoff = System.currentTimeMillis() - maxAgeMs
        dao.purgeOldSynced(SyncStatus.SYNCED, cutoff)
    }
}
