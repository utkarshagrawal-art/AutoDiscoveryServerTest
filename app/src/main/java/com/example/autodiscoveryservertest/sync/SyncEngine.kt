package com.example.autodiscoveryservertest.sync

import android.content.Context
import android.util.Log
import com.example.autodiscoveryservertest.broker.EmbeddedBrokerManager
import com.example.autodiscoveryservertest.config.DeviceRole
import com.example.autodiscoveryservertest.data.db.PosDatabase
import com.example.autodiscoveryservertest.data.repository.InboxRepository
import com.example.autodiscoveryservertest.data.repository.OutboxRepository
import com.example.autodiscoveryservertest.discovery.BrokerInfo
import com.example.autodiscoveryservertest.discovery.MdnsDiscoveryManager
import com.example.autodiscoveryservertest.mqtt.MqttConfig
import com.example.autodiscoveryservertest.mqtt.PosMqttClient
import com.example.autodiscoveryservertest.mqtt.TopicManager
import com.example.autodiscoveryservertest.network.NetworkMonitor
import com.example.autodiscoveryservertest.network.NetworkState
import com.example.autodiscoveryservertest.security.KeyStoreManager
import com.example.autodiscoveryservertest.security.TlsHelper
import com.google.gson.Gson
import com.google.gson.JsonObject
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.collectLatest
import kotlinx.coroutines.flow.debounce
import kotlinx.coroutines.flow.distinctUntilChanged
import kotlinx.coroutines.launch
import org.eclipse.paho.client.mqttv3.IMqttDeliveryToken
import org.eclipse.paho.client.mqttv3.MqttMessage

/**
 * Central orchestrator for the POS sync system. Role-aware.
 *
 * ## SERVER mode lifecycle:
 * ```
 * start()
 *   ├── Start embedded Moquette broker
 *   ├── Advertise via mDNS (_mqtt._tcp)
 *   ├── Connect own MQTT client to localhost
 *   ├── Subscribe + drain outbox
 *   └── Broker stays running regardless of Wi-Fi state
 * ```
 *
 * ## CLIENT mode lifecycle:
 * ```
 * start()
 *   ├── Start network monitor
 *   ├── On Wi-Fi: discover broker via mDNS
 *   ├── On broker found: connect MQTT (TLS optional)
 *   ├── On connected: subscribe + drain outbox
 *   ├── On Wi-Fi lost: go offline, queue locally
 *   ├── On Wi-Fi back: auto-rediscover & reconnect
 *   └── If LAN fails + internet available: cloud fallback
 * ```
 */
class SyncEngine(
    private val context: Context,
    val config: MqttConfig,
    val deviceRole: DeviceRole
) {

    companion object {
        private const val TAG = "SyncEngine"
        private const val CLOUD_FALLBACK_DELAY_MS = 10_000L
        private const val RECONNECT_DELAY_MS = 3_000L
        private const val HEARTBEAT_INTERVAL_MS = 30_000L
        private const val PURGE_INTERVAL_MS = 6 * 60 * 60 * 1000L
        private const val NETWORK_DEBOUNCE_MS = 1_500L
        private const val MDNS_SETTLE_DELAY_MS = 2_000L
    }

    // ── Dependencies ────────────────────────────────────────────────────

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val gson = Gson()

    private val database = PosDatabase.getInstance(context)
    val outboxRepository = OutboxRepository(database.outboxDao())
    val inboxRepository = InboxRepository(database.inboxDao())

    private val keyStoreManager = KeyStoreManager(context)
    private val tlsHelper = TlsHelper(context, keyStoreManager)

    val networkMonitor = NetworkMonitor(context)
    val discoveryManager = MdnsDiscoveryManager(context)
    val topicManager = TopicManager(config)

    private val mqttClient = PosMqttClient(context, config, tlsHelper)
    private val outboxProcessor = OutboxProcessor(outboxRepository, mqttClient, scope)

    private val embeddedBroker: EmbeddedBrokerManager? =
        if (deviceRole == DeviceRole.SERVER) EmbeddedBrokerManager(context) else null

    // ── State ───────────────────────────────────────────────────────────

    private val _state = MutableStateFlow<SyncState>(SyncState.Idle)
    val state: StateFlow<SyncState> = _state.asStateFlow()

    private var networkObserverJob: Job? = null
    private var discoveryObserverJob: Job? = null
    private var heartbeatJob: Job? = null
    private var purgeJob: Job? = null
    private var cloudFallbackJob: Job? = null
    private var reconnectJob: Job? = null

    // Prevents overlapping connect attempts
    @Volatile
    private var connectInProgress = false

    // ── Lifecycle ───────────────────────────────────────────────────────

    fun start() {
        Log.i(TAG, "SyncEngine starting (role=$deviceRole, device=${config.deviceId}, store=${config.storeId})")

        keyStoreManager.ensureDeviceKeyPair()
        startPurgeJob()

        when (deviceRole) {
            DeviceRole.SERVER -> startAsServer()
            DeviceRole.CLIENT -> startAsClient()
        }

        Log.i(TAG, "SyncEngine started")
    }

    fun stop() {
        Log.i(TAG, "SyncEngine stopping")
        heartbeatJob?.cancel()
        purgeJob?.cancel()
        cloudFallbackJob?.cancel()
        networkObserverJob?.cancel()
        discoveryObserverJob?.cancel()
        reconnectJob?.cancel()

        outboxProcessor.stopProcessing()
        mqttClient.destroy()
        discoveryManager.destroy()
        networkMonitor.stopMonitoring()

        embeddedBroker?.stop()

        _state.value = SyncState.Idle
        scope.cancel()
        Log.i(TAG, "SyncEngine stopped")
    }

    // ══════════════════════════════════════════════════════════════════════
    // SERVER MODE
    // ══════════════════════════════════════════════════════════════════════

    private fun startAsServer() {
        _state.value = SyncState.StartingBroker

        scope.launch {
            val started = embeddedBroker?.start() ?: false
            if (!started) {
                _state.value = SyncState.Error("Failed to start embedded broker", 5)
                delay(5_000)
                startAsServer()
                return@launch
            }

            _state.value = SyncState.BrokerRunning(EmbeddedBrokerManager.BROKER_PORT)

            // Advertise via mDNS so clients can find us
            discoveryManager.registerService(
                port = EmbeddedBrokerManager.BROKER_PORT,
                storeName = config.storeId
            )

            // Monitor network for mDNS re-advertisement
            networkMonitor.startMonitoring()
            observeNetworkForServer()

            // Connect our own MQTT client to the local broker
            val localBroker = BrokerInfo(
                host = "127.0.0.1",
                port = EmbeddedBrokerManager.BROKER_PORT,
                serviceName = "local-embedded-broker",
                isLocal = true,
                useTls = false
            )
            connectToBroker(localBroker)
        }
    }

    /**
     * Server monitors network only for mDNS re-advertisement.
     * The broker and local MQTT client run regardless of Wi-Fi state.
     *
     * Uses debounce to avoid rapid re-registration when Android fires
     * multiple network callbacks during a single Wi-Fi reconnect event.
     */
    @OptIn(kotlinx.coroutines.FlowPreview::class)
    private fun observeNetworkForServer() {
        networkObserverJob = scope.launch {
            var wasWifiAvailable = networkMonitor.networkState.value.isWifi

            networkMonitor.networkState
                .debounce(NETWORK_DEBOUNCE_MS)
                .distinctUntilChanged { old, new -> old.isWifi == new.isWifi }
                .collectLatest { networkState ->
                    Log.d(TAG, "[SERVER] Network state (debounced): wifi=${networkState.isWifi}, wasWifi=$wasWifiAvailable")

                    val isWifiNow = networkState.isWifi
                    if (isWifiNow && !wasWifiAvailable) {
                        // Wi-Fi just came back — wait for NSD to settle, then re-advertise
                        Log.i(TAG, "[SERVER] Wi-Fi returned; re-advertising mDNS after settle delay")
                        delay(MDNS_SETTLE_DELAY_MS)
                        retryRegisterService()
                    } else if (!isWifiNow && wasWifiAvailable) {
                        // Wi-Fi lost — unregister so we can re-register cleanly later
                        Log.i(TAG, "[SERVER] Wi-Fi lost; unregistering mDNS")
                        discoveryManager.unregisterService()
                    }
                    wasWifiAvailable = isWifiNow
                }
        }
    }

    /**
     * Retries mDNS registration with backoff, handling the case where
     * a previous unregister hasn't completed yet.
     */
    private suspend fun retryRegisterService(maxRetries: Int = 3) {
        for (attempt in 1..maxRetries) {
            discoveryManager.registerService(
                port = EmbeddedBrokerManager.BROKER_PORT,
                storeName = config.storeId
            )

            // Wait and check if registration succeeded
            delay(2_000L)

            if (discoveryManager.isRegistered.value) {
                Log.i(TAG, "[SERVER] mDNS re-registration succeeded on attempt $attempt")
                return
            }

            Log.w(TAG, "[SERVER] mDNS registration attempt $attempt failed; retrying after delay")
            delay(attempt * 1_000L)
        }
        Log.e(TAG, "[SERVER] mDNS registration failed after $maxRetries attempts")
    }

    // ══════════════════════════════════════════════════════════════════════
    // CLIENT MODE
    // ══════════════════════════════════════════════════════════════════════

    private fun startAsClient() {
        networkMonitor.startMonitoring()
        observeNetworkForClient()
    }

    /**
     * Client monitors network changes and reacts:
     * - Wi-Fi available → discover broker via mDNS → connect
     * - Wi-Fi lost → go offline, queue locally
     * - No LAN but internet → cloud fallback
     *
     * Uses debounce to prevent rapid-fire reconnection attempts when
     * Android emits multiple callbacks during a single Wi-Fi event.
     */
    @OptIn(kotlinx.coroutines.FlowPreview::class)
    private fun observeNetworkForClient() {
        networkObserverJob = scope.launch {
            networkMonitor.networkState
                .debounce(NETWORK_DEBOUNCE_MS)
                .distinctUntilChanged()
                .collectLatest { networkState ->
                    Log.d(TAG, "[CLIENT] Network state (debounced): $networkState")
                    handleClientNetworkChange(networkState)
                }
        }
    }

    private suspend fun handleClientNetworkChange(networkState: NetworkState) {
        when {
            !networkState.isConnected -> {
                goOffline()
            }
            networkState.canReachLan -> {
                cancelCloudFallback()
                // If already connected, verify the connection is still alive
                if (isActivelyConnected()) {
                    Log.d(TAG, "[CLIENT] Already connected; verifying with ping")
                    if (mqttClient.isConnected()) {
                        return
                    }
                    Log.w(TAG, "[CLIENT] Connection stale; reconnecting")
                }
                startLanDiscovery()
            }
            networkState.canReachCloud -> {
                if (isActivelyConnected()) return
                tryCloudFallback()
            }
        }
    }

    /** Returns true if we're in a state that means we have (or are getting) a connection. */
    private fun isActivelyConnected(): Boolean {
        val s = _state.value
        return s is SyncState.Connected || s is SyncState.Syncing
    }

    /** Returns true if we're already in the process of connecting. */
    private fun isConnecting(): Boolean {
        val s = _state.value
        return s is SyncState.Connecting || s is SyncState.Discovering || connectInProgress
    }

    // ── LAN Discovery (Client only) ─────────────────────────────────────

    private suspend fun startLanDiscovery() {
        // Comprehensive guard: don't start if already connected, connecting, or discovering
        if (isActivelyConnected() || isConnecting()) {
            Log.d(TAG, "Already connected or connecting (state=${_state.value}); skipping discovery")
            return
        }

        _state.value = SyncState.Discovering

        // Reset stale broker info and stop any old discovery
        discoveryManager.stopDiscovery()
        discoveryManager.resetBrokerFound()

        // Brief delay for NsdManager to clean up the old discovery session
        delay(500)

        discoveryManager.startDiscovery()

        discoveryObserverJob?.cancel()
        discoveryObserverJob = scope.launch {
            discoveryManager.brokerFound.collect { broker ->
                if (broker != null) {
                    Log.i(TAG, "Broker discovered: ${broker.host}:${broker.port}")
                    discoveryManager.stopDiscovery()
                    connectToBroker(broker)
                }
            }
        }

        // If no broker found within timeout, try cloud fallback
        cloudFallbackJob?.cancel()
        cloudFallbackJob = scope.launch {
            delay(CLOUD_FALLBACK_DELAY_MS)
            if (_state.value is SyncState.Discovering) {
                Log.i(TAG, "LAN discovery timed out; trying cloud fallback")
                discoveryManager.stopDiscovery()
                tryCloudFallback()
            }
        }
    }

    // ══════════════════════════════════════════════════════════════════════
    // SHARED (both server and client)
    // ══════════════════════════════════════════════════════════════════════

    // ── Public API: Enqueue data for sync ───────────────────────────────

    suspend fun enqueueMessage(
        topic: String,
        payload: String,
        qos: Int = 1,
        retain: Boolean = false
    ): String {
        val messageId = outboxRepository.enqueue(topic, payload, qos, retain)
        Log.d(TAG, "Enqueued message $messageId to $topic")
        outboxProcessor.notifyNewMessage()
        return messageId
    }

    suspend fun publishOrder(orderJson: String): String {
        return enqueueMessage(
            topic = topicManager.ordersTopic(),
            payload = orderJson,
            qos = 2
        )
    }

    suspend fun publishInventoryUpdate(inventoryJson: String): String {
        return enqueueMessage(
            topic = topicManager.inventoryTopic(),
            payload = inventoryJson,
            qos = 2
        )
    }

    // ── MQTT Connection ─────────────────────────────────────────────────

    private fun connectToBroker(broker: BrokerInfo) {
        if (connectInProgress) {
            Log.w(TAG, "Connection already in progress; ignoring duplicate connect request")
            return
        }

        scope.launch {
            connectInProgress = true
            _state.value = SyncState.Connecting(broker)

            try {
                // Tear down any existing stale connection first
                try {
                    mqttClient.destroy()
                } catch (e: Exception) {
                    Log.d(TAG, "Cleanup before connect: ${e.message}")
                }

                mqttClient.setMessageListener(createMqttListener())
                mqttClient.connect(broker)
                mqttClient.subscribe(topicManager.getSubscriptionTopics())

                _state.value = SyncState.Connected(broker)

                outboxProcessor.startProcessing()
                startHeartbeat()
                publishPresence("online")

                Log.i(TAG, "Fully connected and syncing via ${if (broker.isLocal) "LAN" else "Cloud"}")
            } catch (e: Exception) {
                Log.e(TAG, "Connection failed", e)
                _state.value = SyncState.Error(e.message ?: "Connection failed", 5)
                scheduleReconnect()
            } finally {
                connectInProgress = false
            }
        }
    }

    // ── Cloud Fallback (Client only) ────────────────────────────────────

    private fun tryCloudFallback() {
        if (config.cloudBrokerUrl.isBlank()) {
            Log.w(TAG, "No cloud broker URL configured; staying offline")
            _state.value = SyncState.Offline
            return
        }

        if (isActivelyConnected() || isConnecting()) {
            return
        }

        val cloudBroker = BrokerInfo(
            host = config.cloudBrokerUrl,
            port = config.cloudBrokerPort,
            serviceName = "cloud-broker",
            isLocal = false,
            useTls = true,
            useWebSocket = true
        )
        connectToBroker(cloudBroker)
    }

    private fun cancelCloudFallback() {
        cloudFallbackJob?.cancel()
        cloudFallbackJob = null
    }

    // ── Offline handling ────────────────────────────────────────────────

    private fun goOffline() {
        if (_state.value is SyncState.Offline) return

        Log.i(TAG, "Going offline — all data will be queued locally")

        // Cancel any pending reconnect
        reconnectJob?.cancel()
        reconnectJob = null

        heartbeatJob?.cancel()
        outboxProcessor.stopProcessing()

        // Stop discovery if in progress
        discoveryObserverJob?.cancel()
        discoveryObserverJob = null
        discoveryManager.stopDiscovery()
        discoveryManager.resetBrokerFound()

        // Tear down MQTT connection
        connectInProgress = false
        mqttClient.destroy()

        _state.value = SyncState.Offline
    }

    // ── Reconnection ────────────────────────────────────────────────────

    private fun scheduleReconnect() {
        reconnectJob?.cancel()
        reconnectJob = scope.launch {
            delay(RECONNECT_DELAY_MS)

            // Don't reconnect if we've gone offline or are already connected
            val currentState = _state.value
            if (currentState is SyncState.Offline ||
                currentState is SyncState.Connected ||
                currentState is SyncState.Syncing) {
                Log.d(TAG, "Skipping reconnect; state=$currentState")
                return@launch
            }

            if (deviceRole == DeviceRole.SERVER) {
                // Server always reconnects to localhost
                val localBroker = BrokerInfo(
                    host = "127.0.0.1",
                    port = EmbeddedBrokerManager.BROKER_PORT,
                    serviceName = "local-embedded-broker",
                    isLocal = true,
                    useTls = false
                )
                connectToBroker(localBroker)
            } else {
                val network = networkMonitor.networkState.value
                when {
                    network.canReachLan -> startLanDiscovery()
                    network.canReachCloud -> tryCloudFallback()
                    else -> goOffline()
                }
            }
        }
    }

    // ── MQTT Message handling ───────────────────────────────────────────

    private fun createMqttListener(): PosMqttClient.MessageListener {
        return object : PosMqttClient.MessageListener {

            override fun onMessageReceived(topic: String, message: MqttMessage) {
                scope.launch {
                    handleIncomingMessage(topic, message)
                }
            }

            override fun onConnectionLost(cause: Throwable?) {
                Log.w(TAG, "MQTT connection lost", cause)
                outboxProcessor.stopProcessing()
                heartbeatJob?.cancel()
                connectInProgress = false

                // Only attempt reconnect if we're not already offline
                if (_state.value !is SyncState.Offline) {
                    _state.value = SyncState.Error("Connection lost", 3)
                    scheduleReconnect()
                }
            }

            override fun onDeliveryComplete(token: IMqttDeliveryToken?) {
                // Handled by OutboxProcessor via publish() return
            }

            override fun onReconnected() {
                Log.i(TAG, "MQTT auto-reconnected; re-subscribing and resuming outbox")
                connectInProgress = false
                scope.launch {
                    try {
                        mqttClient.subscribe(topicManager.getSubscriptionTopics())
                        _state.value = SyncState.Connected(
                            BrokerInfo(
                                host = "reconnected",
                                port = 0,
                                serviceName = "auto-reconnect",
                                isLocal = deviceRole == DeviceRole.SERVER
                            )
                        )
                        outboxProcessor.startProcessing()
                        startHeartbeat()
                    } catch (e: Exception) {
                        Log.e(TAG, "Error re-subscribing after reconnect", e)
                        scheduleReconnect()
                    }
                }
            }
        }
    }

    private suspend fun handleIncomingMessage(topic: String, message: MqttMessage) {
        val payloadStr = String(message.payload, Charsets.UTF_8)
        val category = topicManager.extractCategory(topic)
        val senderDeviceId = topicManager.extractDeviceId(topic)

        Log.d(TAG, "Incoming [$category] from $senderDeviceId: ${payloadStr.take(100)}")

        // Skip messages from ourselves
        if (senderDeviceId == config.deviceId) return

        val messageId = extractMessageId(payloadStr) ?: return

        val isNew = inboxRepository.receiveIfNew(
            messageId = messageId,
            topic = topic,
            payload = payloadStr,
            qos = message.qos
        )

        if (!isNew) {
            Log.d(TAG, "Duplicate message $messageId ignored")
            return
        }

        when (category) {
            "orders" -> handleOrderMessage(payloadStr, messageId)
            "inventory" -> handleInventoryMessage(payloadStr, messageId)
            "ack" -> handleAckMessage(payloadStr, messageId)
            "config" -> handleConfigMessage(payloadStr, messageId)
            "heartbeat" -> { /* Presence only */ }
        }

        inboxRepository.markProcessed(messageId)
    }

    private fun extractMessageId(payload: String): String? {
        return try {
            val json = gson.fromJson(payload, JsonObject::class.java)
            json.get("messageId")?.asString
        } catch (e: Exception) {
            Log.w(TAG, "Failed to extract messageId from payload", e)
            null
        }
    }

    private suspend fun handleOrderMessage(payload: String, messageId: String) {
        Log.i(TAG, "Processing order: $messageId")
    }

    private suspend fun handleInventoryMessage(payload: String, messageId: String) {
        Log.i(TAG, "Processing inventory update: $messageId")
    }

    private suspend fun handleAckMessage(payload: String, messageId: String) {
        try {
            val json = gson.fromJson(payload, JsonObject::class.java)
            val ackedMessageId = json.get("ackedMessageId")?.asString ?: return
            outboxRepository.markSynced(ackedMessageId)
            Log.i(TAG, "App-level ACK received for $ackedMessageId")
        } catch (e: Exception) {
            Log.w(TAG, "Failed to process ACK", e)
        }
    }

    private suspend fun handleConfigMessage(payload: String, messageId: String) {
        Log.i(TAG, "Config update received: $messageId")
    }

    // ── Heartbeat ───────────────────────────────────────────────────────

    private fun startHeartbeat() {
        heartbeatJob?.cancel()
        heartbeatJob = scope.launch {
            while (true) {
                try {
                    publishPresence("online")
                } catch (e: Exception) {
                    Log.w(TAG, "Heartbeat failed", e)
                }
                delay(HEARTBEAT_INTERVAL_MS)
            }
        }
    }

    private suspend fun publishPresence(status: String) {
        if (!mqttClient.isConnected()) return
        val payload = """{"messageId":"hb-${System.currentTimeMillis()}","device":"${config.deviceId}","role":"${deviceRole.name}","status":"$status","ts":${System.currentTimeMillis()}}"""
        try {
            mqttClient.publish(
                topic = topicManager.heartbeatTopic(),
                payload = payload.toByteArray(),
                qos = 0,
                retain = true
            )
        } catch (e: Exception) {
            Log.w(TAG, "Presence publish failed", e)
        }
    }

    // ── Maintenance ─────────────────────────────────────────────────────

    private fun startPurgeJob() {
        purgeJob = scope.launch {
            while (true) {
                delay(PURGE_INTERVAL_MS)
                try {
                    outboxRepository.purgeOlderThan()
                    inboxRepository.purgeOlderThan()
                    Log.d(TAG, "Purged old synced/processed messages")
                } catch (e: Exception) {
                    Log.w(TAG, "Purge failed", e)
                }
            }
        }
    }
}
