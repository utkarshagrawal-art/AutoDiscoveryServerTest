package com.example.autodiscoveryservertest.data.dao

import androidx.room.Dao
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.Query
import com.example.autodiscoveryservertest.data.entity.InboxMessage
import kotlinx.coroutines.flow.Flow

@Dao
interface InboxDao {

    /**
     * INSERT … IGNORE ensures idempotency: if the same messageId arrives
     * again (MQTT retry or duplicate), the row is silently skipped.
     * Returns the rowId or -1 if ignored.
     */
    @Insert(onConflict = OnConflictStrategy.IGNORE)
    suspend fun insert(message: InboxMessage): Long

    @Query("SELECT EXISTS(SELECT 1 FROM inbox_messages WHERE messageId = :messageId)")
    suspend fun exists(messageId: String): Boolean

    @Query(
        """
        UPDATE inbox_messages
        SET processed = 1, processedAt = :timestamp
        WHERE messageId = :messageId
        """
    )
    suspend fun markProcessed(messageId: String, timestamp: Long)

    @Query("SELECT * FROM inbox_messages WHERE processed = 0 ORDER BY receivedAt ASC")
    suspend fun getUnprocessed(): List<InboxMessage>

    @Query("DELETE FROM inbox_messages WHERE processed = 1 AND processedAt < :before")
    suspend fun purgeOldProcessed(before: Long)

    /** Live count of all received messages. */
    @Query("SELECT COUNT(*) FROM inbox_messages")
    fun totalCount(): Flow<Int>

    /** Live feed of the most recent messages (newest first). */
    @Query("SELECT * FROM inbox_messages ORDER BY receivedAt DESC LIMIT :limit")
    fun getRecent(limit: Int): Flow<List<InboxMessage>>
}
