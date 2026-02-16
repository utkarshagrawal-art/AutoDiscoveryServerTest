package com.example.autodiscoveryservertest.broker

import android.content.Context
import android.util.Log
import io.moquette.broker.Server
import io.moquette.broker.config.MemoryConfig
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import java.util.Properties

/**
 * Manages a Moquette MQTT broker embedded inside the Android app.
 *
 * This is only used when the device role is SERVER. The broker:
 *   - Listens on [BROKER_PORT] (plain TCP) for LAN clients
 *   - Supports QoS 0, 1, 2 and persistent sessions
 *   - Uses in-memory persistence (fast, data survives only while running)
 *   - Allows anonymous connections (secured at the LAN/network level)
 *
 * The server device's own MQTT client connects to `127.0.0.1:BROKER_PORT`
 * so it participates in the same pub/sub topic space as all clients.
 *
 * For production hardening:
 *   - Enable TLS by providing keystore paths in the Moquette config
 *   - Switch to file-based persistence for crash safety
 *   - Add an IAuthenticator implementation for device authentication
 *
 * @see io.moquette.broker.Server
 */
class EmbeddedBrokerManager(private val context: Context) {

    companion object {
        private const val TAG = "EmbeddedBroker"
        const val BROKER_PORT = 1883
        const val BROKER_HOST = "0.0.0.0"
    }

    private var server: Server? = null

    private val _isRunning = MutableStateFlow(false)
    val isRunning: StateFlow<Boolean> = _isRunning.asStateFlow()

    /**
     * Starts the embedded MQTT broker.
     *
     * @return true if the broker started successfully, false on failure.
     */
    fun start(): Boolean {
        if (server != null) {
            Log.w(TAG, "Broker already running")
            return true
        }

        return try {
            Log.i(TAG, "Starting embedded MQTT broker on $BROKER_HOST:$BROKER_PORT")

            val dataDir = context.getDir("moquette_data", Context.MODE_PRIVATE)
            val h2File = dataDir.resolve("moquette_store.h2").absolutePath

            Log.d(TAG, "Moquette data dir: ${dataDir.absolutePath}")

            val props = Properties().apply {
                setProperty("port", BROKER_PORT.toString())
                setProperty("host", BROKER_HOST)
                setProperty("allow_anonymous", "true")
                setProperty("allow_zero_byte_client_id", "false")
                // data_path tells Moquette where to write files (must be writable by the app)
                setProperty("data_path", dataDir.absolutePath)
                // H2 persistence file inside the app's private directory
                setProperty("persistent_store", h2File)
            }

            val config = MemoryConfig(props)
            val mqttBroker = Server()
            mqttBroker.startServer(config)

            server = mqttBroker
            _isRunning.value = true
            Log.i(TAG, "Embedded MQTT broker started successfully on port $BROKER_PORT")
            true
        } catch (e: Exception) {
            Log.e(TAG, "Failed to start embedded MQTT broker", e)
            _isRunning.value = false
            false
        }
    }

    /**
     * Stops the embedded broker gracefully.
     */
    fun stop() {
        try {
            server?.let { broker ->
                Log.i(TAG, "Stopping embedded MQTT broker")
                broker.stopServer()
                Log.i(TAG, "Embedded MQTT broker stopped")
            }
        } catch (e: Exception) {
            Log.e(TAG, "Error stopping broker", e)
        } finally {
            server = null
            _isRunning.value = false
        }
    }
}
