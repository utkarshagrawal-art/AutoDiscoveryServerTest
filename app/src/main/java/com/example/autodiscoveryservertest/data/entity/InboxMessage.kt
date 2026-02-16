package com.example.autodiscoveryservertest.data.entity

import androidx.room.Entity
import androidx.room.Index
import androidx.room.PrimaryKey

/**
 * Persistent inbox entry. Messages received from the MQTT broker are persisted
 * here before being processed, providing crash-safety and deduplication.
 *
 * The messageId is extracted from the incoming MQTT payload (set by the sender)
 * so that retransmissions of the same logical message are silently deduplicated
 * via INSERT … ON CONFLICT IGNORE.
 */
@Entity(
    tableName = "inbox_messages",
    indices = [
        Index(value = ["processed", "receivedAt"])
    ]
)
data class InboxMessage(
    @PrimaryKey
    val messageId: String,
    val topic: String,
    val payload: String,
    val qos: Int = 1,
    val receivedAt: Long = System.currentTimeMillis(),
    val processedAt: Long? = null,
    val processed: Boolean = false
)
