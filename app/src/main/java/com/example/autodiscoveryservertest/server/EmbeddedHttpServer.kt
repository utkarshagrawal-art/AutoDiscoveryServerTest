package com.example.autodiscoveryservertest.server

import android.content.Context
import android.util.Log
import com.example.autodiscoveryservertest.api.SimpleValueRequest
import com.example.autodiscoveryservertest.api.SimpleValueResponse
import com.example.autodiscoveryservertest.data.db.PosDatabase
import com.example.autodiscoveryservertest.data.entity.RelayMessage
import io.ktor.http.HttpStatusCode
import io.ktor.serialization.gson.gson
import io.ktor.server.application.call
import io.ktor.server.application.install
import io.ktor.server.engine.embeddedServer
import io.ktor.server.plugins.contentnegotiation.ContentNegotiation
import io.ktor.server.request.receive
import io.ktor.server.response.respond
import io.ktor.server.routing.get
import io.ktor.server.routing.post
import io.ktor.server.routing.routing
import io.ktor.server.cio.CIO
import io.ktor.server.engine.ApplicationEngine
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.util.UUID

/**
 * Embedded Ktor HTTP server for the POS sync API.
 * Used when device role is SERVER. Clients and the server's own sync engine call these endpoints.
 */
class EmbeddedHttpServer(private val context: Context) {

    companion object {
        private const val TAG = "EmbeddedHttpServer"
        const val DEFAULT_PORT = 8080
    }

    private var server: ApplicationEngine? = null

    private val relayDao get() = PosDatabase.getInstance(context).relayDao()

    fun start(port: Int = DEFAULT_PORT): Boolean {
        if (server != null) {
            Log.w(TAG, "Server already running")
            return true
        }
        return try {
            Log.i(TAG, "Starting Ktor server on port $port")
            server = embeddedServer(CIO, port = port) {
                install(ContentNegotiation) {
                    gson()
                }
                routing {

                    post("sync/simple") {
                        val request = call.receive<SimpleValueRequest>()
                        val entity = RelayMessage(
                            messageId = UUID.randomUUID().toString(),
                            topic = "simple/value",
                            payload = request.value,
                            qos = 0,
                            senderDeviceId = request.deviceId
                        )
                        withContext(Dispatchers.IO) {
                            relayDao.insertAll(listOf(entity))
                        }
                        call.respond(
                            SimpleValueResponse(
                                success = true,
                                message = "Stored successfully",
                                storedValue = request.value
                            )
                        )
                    }
                }
            }
            server?.start(wait = false)
            Log.i(TAG, "Ktor server started on port $port")
            true
        } catch (e: Exception) {
            Log.e(TAG, "Failed to start Ktor server", e)
            false
        }
    }

    fun stop() {
        try {
            server?.stop(1000, 2000)
            Log.i(TAG, "Ktor server stopped")
        } catch (e: Exception) {
            Log.w(TAG, "Error stopping server", e)
        } finally {
            server = null
        }
    }
}
