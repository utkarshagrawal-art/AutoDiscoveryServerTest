package com.example.autodiscoveryservertest.api

import com.google.gson.annotations.SerializedName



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
