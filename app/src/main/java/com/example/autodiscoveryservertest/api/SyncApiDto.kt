package com.example.autodiscoveryservertest.api

import com.google.gson.annotations.SerializedName

/** Request body for POST /sync/outbox */
data class OutboxPushRequest(
    @SerializedName("deviceId") val deviceId: String,
    @SerializedName("messages") val messages: List<OutboxMessageDto>
)

data class OutboxMessageDto(
    @SerializedName("messageId") val messageId: String,
    @SerializedName("topic") val topic: String,
    @SerializedName("payload") val payload: String,
    @SerializedName("qos") val qos: Int = 1
)

/** Response from GET /sync/inbox — list of messages for this device */
data class InboxPullResponse(
    @SerializedName("messages") val messages: List<InboxMessageDto>
)

data class InboxMessageDto(
    @SerializedName("messageId") val messageId: String,
    @SerializedName("topic") val topic: String,
    @SerializedName("payload") val payload: String,
    @SerializedName("qos") val qos: Int = 1,
    @SerializedName("senderDeviceId") val senderDeviceId: String?
)

/** Request body for POST /sync/simple */
data class SimpleValueRequest(
    @SerializedName("deviceId") val deviceId: String,
    @SerializedName("value") val value: String
)

data class SimpleValueResponse(
    @SerializedName("success") val success: Boolean,
    @SerializedName("message") val message: String,
    @SerializedName("storedValue") val storedValue: String
)
