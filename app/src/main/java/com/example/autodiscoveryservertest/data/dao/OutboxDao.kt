package com.example.autodiscoveryservertest.data.dao

import androidx.room.Dao
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.Query
import com.example.autodiscoveryservertest.data.entity.OutboxMessage
import com.example.autodiscoveryservertest.data.entity.SyncStatus
import kotlinx.coroutines.flow.Flow

@Dao
interface OutboxDao {

    @Insert(onConflict = OnConflictStrategy.REPLACE)
    suspend fun insert(message: OutboxMessage)

    @Query(
        """
        SELECT * FROM outbox_messages
        WHERE status IN (:statuses)
        ORDER BY createdAt ASC
        LIMIT :limit
        """
    )
    suspend fun getByStatuses(statuses: List<SyncStatus>, limit: Int): List<OutboxMessage>

    @Query(
        """
        UPDATE outbox_messages
        SET status = :status,
            lastAttemptAt = :timestamp,
            attemptCount = attemptCount + 1
        WHERE messageId = :messageId
        """
    )
    suspend fun updateStatus(messageId: String, status: SyncStatus, timestamp: Long)

    @Query(
        """
        UPDATE outbox_messages
        SET status = :status, ackedAt = :timestamp
        WHERE messageId = :messageId
        """
    )
    suspend fun markAcked(messageId: String, status: SyncStatus, timestamp: Long)

    @Query("SELECT COUNT(*) FROM outbox_messages WHERE status IN (:statuses)")
    fun countByStatuses(statuses: List<SyncStatus>): Flow<Int>

    @Query("SELECT * FROM outbox_messages WHERE messageId = :messageId")
    suspend fun getById(messageId: String): OutboxMessage?

    @Query("DELETE FROM outbox_messages WHERE status = :status AND ackedAt < :before")
    suspend fun purgeOldSynced(status: SyncStatus, before: Long)

    @Query(
        """
        UPDATE outbox_messages
        SET status = 'PENDING'
        WHERE status = 'SENDING'
        """
    )
    suspend fun resetStaleInFlight()

    /** Live count of successfully synced messages. */
    @Query("SELECT COUNT(*) FROM outbox_messages WHERE status = :status")
    fun countSynced(status: SyncStatus): Flow<Int>
}
