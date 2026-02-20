package com.example.autodiscoveryservertest.data.entity

import androidx.room.Entity
import androidx.room.Index
import androidx.room.PrimaryKey

/**
 * Server-side relay: messages received via POST /sync/outbox are stored here.
 * GET /sync/inbox?deviceId=X returns rows where senderDeviceId != X.
 */
@Entity(
    tableName = "relay_messages",
    indices = [Index(value = ["senderDeviceId", "createdAt"])]
)
data class RelayMessage(
    @PrimaryKey
    val messageId: String,
    val topic: String,
    val payload: String,
    val qos: Int = 1,
    val senderDeviceId: String,
    val createdAt: Long = System.currentTimeMillis()
)
