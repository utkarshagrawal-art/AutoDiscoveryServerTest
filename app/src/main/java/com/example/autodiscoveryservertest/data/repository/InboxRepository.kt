package com.example.autodiscoveryservertest.data.repository

import com.example.autodiscoveryservertest.data.dao.InboxDao
import com.example.autodiscoveryservertest.data.entity.InboxMessage
import kotlinx.coroutines.flow.Flow

/**
 * Abstraction over [InboxDao] for crash-safe, deduplicated message ingestion.
 *
 * Usage:
 *   1. On MQTT message arrival, call [receiveIfNew] — duplicate messageIds
 *      are silently ignored via INSERT … ON CONFLICT IGNORE.
 *   2. Application logic processes the message.
 *   3. Call [markProcessed] to flag it as handled.
 *   4. Periodically purge old processed rows.
 */
class InboxRepository(private val dao: InboxDao) {

    /**
     * Returns true if this is a new message (inserted), false if it was a duplicate.
     */
    suspend fun receiveIfNew(
        messageId: String,
        topic: String,
        payload: String,
        qos: Int = 1
    ): Boolean {
        val message = InboxMessage(
            messageId = messageId,
            topic = topic,
            payload = payload,
            qos = qos
        )
        val rowId = dao.insert(message)
        return rowId != -1L
    }

    suspend fun markProcessed(messageId: String) {
        dao.markProcessed(messageId, System.currentTimeMillis())
    }

    suspend fun getUnprocessed(): List<InboxMessage> {
        return dao.getUnprocessed()
    }

    suspend fun purgeOlderThan(maxAgeMs: Long = 7 * 24 * 60 * 60 * 1000L) {
        val cutoff = System.currentTimeMillis() - maxAgeMs
        dao.purgeOldProcessed(cutoff)
    }

    /** Live count of all received messages. */
    fun totalCount(): Flow<Int> = dao.totalCount()

    /** Live feed of the most recent messages (newest first). */
    fun recentMessages(limit: Int = 20): Flow<List<InboxMessage>> = dao.getRecent(limit)
}
