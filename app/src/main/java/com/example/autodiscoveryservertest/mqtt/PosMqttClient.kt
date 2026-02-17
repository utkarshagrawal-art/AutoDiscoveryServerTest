package com.example.autodiscoveryservertest.mqtt

import android.content.Context
import android.util.Log
import com.example.autodiscoveryservertest.discovery.BrokerInfo
import com.example.autodiscoveryservertest.security.TlsHelper
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withContext
import org.eclipse.paho.client.mqttv3.IMqttActionListener
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken
import org.eclipse.paho.client.mqttv3.IMqttToken
import org.eclipse.paho.client.mqttv3.MqttAsyncClient
import org.eclipse.paho.client.mqttv3.MqttCallbackExtended
import org.eclipse.paho.client.mqttv3.MqttConnectOptions
import org.eclipse.paho.client.mqttv3.MqttMessage
import org.eclipse.paho.client.mqttv3.persist.MqttDefaultFilePersistence
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException

/**
 * Production-grade MQTT client wrapper around Eclipse Paho.
 *
 * Key design decisions:
 *   - Uses [MqttAsyncClient] for non-blocking operations.
 *   - All public methods are suspend functions wrapping Paho's callback-based API.
 *   - File-based persistence ([MqttDefaultFilePersistence]) ensures QoS 1/2
 *     in-flight messages survive app crashes.
 *   - CleanSession = false: the broker holds subscriptions and queued messages
 *     while the device is offline.
 *   - Paho's built-in auto-reconnect is enabled as a safety net, but the
 *     SyncEngine also manages reconnection for full control.
 *
 * Threading: all callbacks dispatch to the IO dispatcher; callers can safely
 * call from any coroutine context.
 */
class PosMqttClient(
    private val context: Context,
    private val config: MqttConfig,
    private val tlsHelper: TlsHelper
) {

    companion object {
        private const val TAG = "PosMqttClient"
    }

    private var mqttClient: MqttAsyncClient? = null
    private var messageListener: MessageListener? = null
    private var currentBroker: BrokerInfo? = null

    // ── Public API ──────────────────────────────────────────────────────

    fun setMessageListener(listener: MessageListener) {
        this.messageListener = listener
    }

    fun isConnected(): Boolean {
        return try {
            mqttClient?.isConnected == true
        } catch (e: Exception) {
            false
        }
    }

    /**
     * Returns the broker information for the current connection, or null if not connected.
     */
    fun getCurrentBroker(): BrokerInfo? = currentBroker

    /**
     * Connects to the given broker. Destroys any existing client first
     * to ensure a clean state.
     * to ensure a clean state.
     *
     * @throws Exception if connection fails (timeout, auth rejected, TLS error).
     */
    suspend fun connect(brokerInfo: BrokerInfo) = withContext(Dispatchers.IO) {
        // Always destroy old client to prevent stale state
        destroyInternal()

        val serverUri = buildServerUri(brokerInfo)
        Log.i(TAG, "Connecting to $serverUri (TLS=${brokerInfo.useTls}, WS=${brokerInfo.useWebSocket}1, Host=${brokerInfo.host}), Port=${brokerInfo}, ")

        val persistenceDir = context.getDir("mqtt_persistence", Context.MODE_PRIVATE)
        val persistence = MqttDefaultFilePersistence(persistenceDir.absolutePath)

        val client = MqttAsyncClient(serverUri, config.clientId, persistence)
        mqttClient = client
        currentBroker = brokerInfo

        client.setCallback(createCallback())

        val options = buildConnectOptions(brokerInfo)

        suspendCancellableCoroutine { cont ->
            client.connect(options, null, object : IMqttActionListener {
                override fun onSuccess(asyncActionToken: IMqttToken?) {
                    Log.i(TAG, "Connected to $serverUri")
                    cont.resume(Unit)
                }

                override fun onFailure(asyncActionToken: IMqttToken?, exception: Throwable?) {
                    Log.e(TAG, "Connection failed to $serverUri", exception)
                    cont.resumeWithException(
                        exception ?: RuntimeException("MQTT connection failed")
                    )
                }
            })

            cont.invokeOnCancellation {
                try {
                    client.disconnectForcibly(0, 0)
                } catch (_: Exception) {
                }
            }
        }
    }

    /** Graceful disconnect with a 5-second quiesce period. */
    suspend fun disconnect() = withContext(Dispatchers.IO) {
        disconnectInternal()
    }

    /**
     * Publishes a message. Returns the [IMqttDeliveryToken] so callers
     * can track delivery completion for QoS 1/2.
     */
    suspend fun publish(
        topic: String,
        payload: ByteArray,
        qos: Int = 1,
        retain: Boolean = false
    ): IMqttDeliveryToken = withContext(Dispatchers.IO) {
        val client = mqttClient ?: throw IllegalStateException("Not connected")
        val message = MqttMessage(payload).apply {
            this.qos = qos
            isRetained = retain
        }

        suspendCancellableCoroutine { cont ->
            client.publish(topic, message, null, object : IMqttActionListener {
                override fun onSuccess(asyncActionToken: IMqttToken?) {
                    Log.d(TAG, "Published to $topic (QoS=$qos, ${payload.size} bytes)")
                    cont.resume(asyncActionToken as IMqttDeliveryToken)
                }

                override fun onFailure(asyncActionToken: IMqttToken?, exception: Throwable?) {
                    Log.e(TAG, "Publish failed to $topic", exception)
                    cont.resumeWithException(
                        exception ?: RuntimeException("Publish failed")
                    )
                }
            })
        }
    }

    /** Subscribes to multiple topics at specified QoS levels. */
    suspend fun subscribe(topicsAndQos: List<Pair<String, Int>>) = withContext(Dispatchers.IO) {
        val client = mqttClient ?: throw IllegalStateException("Not connected")
        val topics = topicsAndQos.map { it.first }.toTypedArray()
        val qosLevels = topicsAndQos.map { it.second }.toIntArray()

        suspendCancellableCoroutine { cont ->
            client.subscribe(topics, qosLevels, null, object : IMqttActionListener {
                override fun onSuccess(asyncActionToken: IMqttToken?) {
                    Log.i(TAG, "Subscribed to ${topics.size} topics")
                    cont.resume(Unit)
                }

                override fun onFailure(asyncActionToken: IMqttToken?, exception: Throwable?) {
                    Log.e(TAG, "Subscribe failed", exception)
                    cont.resumeWithException(
                        exception ?: RuntimeException("Subscribe failed")
                    )
                }
            })
        }
    }

    /**
     * Tears down the MQTT client completely. Safe to call multiple times
     * or when already disconnected.
     */
    fun destroy() {
        destroyInternal()
    }

    // ── Internal ────────────────────────────────────────────────────────

    private fun destroyInternal() {
        val client = mqttClient ?: return
        mqttClient = null
        currentBroker = null

        try {
            // Disable auto-reconnect before disconnecting to prevent
            // Paho from reconnecting while we're tearing down
            if (client.isConnected) {
                client.disconnect(2000L).waitForCompletion(3000L)
            }
        } catch (e: Exception) {
            Log.d(TAG, "Graceful disconnect failed; forcing: ${e.message}")
            try {
                client.disconnectForcibly(0, 1000)
            } catch (_: Exception) { }
        }

        try {
            client.close()
        } catch (e: Exception) {
            Log.d(TAG, "Error closing client: ${e.message}")
        }
    }

    private fun buildServerUri(broker: BrokerInfo): String {
        return when {
            broker.useWebSocket && broker.useTls -> "wss://${broker.host}:${broker.port}"
            broker.useWebSocket -> "ws://${broker.host}:${broker.port}"
            broker.useTls -> "ssl://${broker.host}:${broker.port}"
            else -> "tcp://${broker.host}:${broker.port}"
        }
    }

    private fun buildConnectOptions(broker: BrokerInfo): MqttConnectOptions {
        return MqttConnectOptions().apply {
            isCleanSession = config.cleanSession
            keepAliveInterval = config.keepAliveInterval
            connectionTimeout = config.connectionTimeout
            maxInflight = config.maxInflight
            isAutomaticReconnect = config.autoReconnect
            Log.d(TAG, "Building connect options: autoReconnect=${config.autoReconnect}, cleanSession=$isCleanSession")

            // MQTT Last Will — other devices know when this one drops
            setWill(
                "pos/${config.storeId}/heartbeat/${config.deviceId}",
                """{"status":"offline","device":"${config.deviceId}"}""".toByteArray(),
                1,
                true
            )

            if (broker.useTls) {
                socketFactory = if (config.useMtls) {
                    tlsHelper.createSslSocketFactory(useMtls = true)
                } else {
                    try {
                        tlsHelper.createSslSocketFactory(useMtls = false)
                    } catch (e: Exception) {
                        Log.w(TAG, "Falling back to insecure TLS for development", e)
                        tlsHelper.createInsecureSocketFactory()
                    }
                }
            }

            userName = config.deviceId
            password = config.deviceId.toCharArray()
        }
    }

    private fun createCallback(): MqttCallbackExtended {
        return object : MqttCallbackExtended {
            override fun connectComplete(reconnect: Boolean, serverURI: String?) {
                Log.i(TAG, "Connect complete (reconnect=$reconnect, server=$serverURI)")
                if (reconnect) {
                    messageListener?.onReconnected()
                }
            }

            override fun connectionLost(cause: Throwable?) {
                Log.w(TAG, "Connection lost", cause)
                messageListener?.onConnectionLost(cause)
            }

            override fun messageArrived(topic: String?, message: MqttMessage?) {
                if (topic != null && message != null) {
                    Log.d(TAG, "Message arrived: $topic (${message.payload.size} bytes, QoS=${message.qos})")
                    messageListener?.onMessageReceived(topic, message)
                }
            }

            override fun deliveryComplete(token: IMqttDeliveryToken?) {
                Log.d(TAG, "Delivery complete: messageId=${token?.messageId}")
                messageListener?.onDeliveryComplete(token)
            }
        }
    }

    private fun disconnectInternal() {
        try {
            mqttClient?.let { client ->
                if (client.isConnected) {
                    client.disconnect(5000L).waitForCompletion(5000L)
                }
                client.close()
            }
        } catch (e: Exception) {
            Log.w(TAG, "Error during disconnect", e)
            mqttClient?.disconnectForcibly(0, 0)
        }
        mqttClient = null
    }

    // ── Callback interface ──────────────────────────────────────────────

    interface MessageListener {
        fun onMessageReceived(topic: String, message: MqttMessage)
        fun onConnectionLost(cause: Throwable?)
        fun onDeliveryComplete(token: IMqttDeliveryToken?)
        fun onReconnected()
    }
}
