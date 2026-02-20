package com.example.autodiscoveryservertest.data.dao

import androidx.room.Dao
import androidx.room.Insert
import androidx.room.OnConflictStrategy
import androidx.room.Query
import com.example.autodiscoveryservertest.data.entity.RelayMessage
import kotlinx.coroutines.flow.Flow

@Dao
interface RelayDao {

    @Insert(onConflict = OnConflictStrategy.IGNORE)
    suspend fun insertAll(messages: List<RelayMessage>)

    /** Returns messages not sent by [excludeDeviceId] (inbox for that device). */
    @Query(
        """
        SELECT * FROM relay_messages
        WHERE senderDeviceId != :excludeDeviceId
        ORDER BY createdAt ASC
        """
    )
    suspend fun getInboxForDevice(excludeDeviceId: String): List<RelayMessage>

    @Query("DELETE FROM relay_messages WHERE createdAt < :before")
    suspend fun purgeOlderThan(before: Long)

    @Query("SELECT COUNT(*) FROM relay_messages")
    fun countAllFlow(): Flow<Int>

    @Query("SELECT * FROM relay_messages ORDER BY createdAt DESC LIMIT 1")
    fun latestMessageFlow(): Flow<RelayMessage?>
}
