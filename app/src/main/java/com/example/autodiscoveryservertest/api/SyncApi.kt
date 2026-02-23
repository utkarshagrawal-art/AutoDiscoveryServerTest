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
     * Simple one-shot API: client sends a value, server stores it in DB, returns success.
     */
    @POST("sync/simple")
    suspend fun postSimpleValue(@Body request: SimpleValueRequest): Response<SimpleValueResponse>
}
