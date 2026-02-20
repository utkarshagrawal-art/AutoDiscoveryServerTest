package com.example.autodiscoveryservertest.api

import retrofit2.Response
import retrofit2.http.Body
import retrofit2.http.GET
import retrofit2.http.POST
import retrofit2.http.Query

/**
 * HTTP API for POS sync. Server is Ktor; client uses Retrofit.
 */
interface SyncApi {

    /**
     * Push outbox messages to the server. Server stores them for other devices to pull.
     */
    @POST("sync/outbox")
    suspend fun postOutbox(@Body request: OutboxPushRequest): Response<Unit>

    /**
     * Pull inbox messages for this device (messages sent by other devices).
     */

    @GET("sync/inbox")
    suspend fun getInbox(
        @Query("deviceId") deviceId: String
    ): Response<InboxPullResponse>

    /**
     * Simple one-shot API: client sends a value, server stores it in DB, returns success.
     */
    @POST("sync/simple")
    suspend fun postSimpleValue(@Body request: SimpleValueRequest): Response<SimpleValueResponse>
}
