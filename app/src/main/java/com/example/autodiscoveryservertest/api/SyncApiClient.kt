package com.example.autodiscoveryservertest.api

import com.example.autodiscoveryservertest.discovery.BrokerInfo
import com.google.gson.GsonBuilder
import okhttp3.OkHttpClient
import retrofit2.Retrofit
import retrofit2.converter.gson.GsonConverterFactory
import java.util.concurrent.TimeUnit

/**
 * Builds a [SyncApi] Retrofit client for a given server (host:port).
 * Uses HTTP (no TLS) for LAN; base URL is derived from [BrokerInfo].
 */
object SyncApiClient {

    private val gson = GsonBuilder().setLenient().create()

    private val okHttp = OkHttpClient.Builder()
        .connectTimeout(15, TimeUnit.SECONDS)
        .readTimeout(30, TimeUnit.SECONDS)
        .writeTimeout(30, TimeUnit.SECONDS)
        .build()

    /**
     * Creates a [SyncApi] that talks to the server at [broker.host]:[broker.port].
     * Scheme is http (LAN); for cloud fallback use a BrokerInfo with host that includes scheme or use a different method.
     */
    fun create(broker: BrokerInfo): SyncApi {
        val scheme = if (broker.useTls) "https" else "http"
        val baseUrl = "$scheme://${broker.host}:${broker.port}/"
        return Retrofit.Builder()
            .baseUrl(baseUrl)
            .client(okHttp)
            .addConverterFactory(GsonConverterFactory.create(gson))
            .build()
            .create(SyncApi::class.java)
    }
}
