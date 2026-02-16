package com.example.autodiscoveryservertest.data.entity

import androidx.room.Entity
import androidx.room.Index
import androidx.room.PrimaryKey

/**
 * Persistent outbox entry. Every piece of data destined for the broker is written
 * here *before* any network call is attempted, guaranteeing zero data loss even
 * if the app crashes or Wi-Fi drops mid-publish.
 *
 * The messageId is a UUID generated at creation time and is used as the
 * idempotency key on the receiving end — duplicates are safe and expected
 * during retries.
 */
@Entity(
    tableName = "outbox_messages",
    indices = [
        Index(value = ["status", "createdAt"]),
        Index(value = ["topic"])
    ]
)
data class OutboxMessage(
    @PrimaryKey
    val messageId: String,
    val topic: String,
    val payload: String,
    val qos: Int = 1,
    val retainFlag: Boolean = false,
    val status: SyncStatus = SyncStatus.PENDING,
    val createdAt: Long = System.currentTimeMillis(),
    val lastAttemptAt: Long? = null,
    val attemptCount: Int = 0,
    val ackedAt: Long? = null
)
