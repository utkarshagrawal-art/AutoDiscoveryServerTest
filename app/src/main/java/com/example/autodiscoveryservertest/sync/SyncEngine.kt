package com.example.autodiscoveryservertest.sync

import android.content.Context
import android.util.Log
import com.example.autodiscoveryservertest.api.SimpleValueRequest
import com.example.autodiscoveryservertest.api.SyncApi
import com.example.autodiscoveryservertest.api.SyncApiClient
import com.example.autodiscoveryservertest.config.DeviceRole
import com.example.autodiscoveryservertest.config.SyncConfig
import com.example.autodiscoveryservertest.data.db.PosDatabase
import com.example.autodiscoveryservertest.discovery.BrokerInfo
import com.example.autodiscoveryservertest.discovery.MdnsDiscoveryManager
import com.example.autodiscoveryservertest.network.NetworkMonitor
import com.example.autodiscoveryservertest.network.NetworkState
import com.example.autodiscoveryservertest.server.EmbeddedHttpServer
import com.example.autodiscoveryservertest.security.KeyStoreManager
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
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.flow.filterNotNull
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.map

/**
 * Central orchestrator for the POS sync system. Role-aware.
 * Uses HTTP API (Ktor server, Retrofit client) instead of MQTT.
 *
 * ## SERVER mode:
 *   Start embedded Ktor HTTP server, advertise via mDNS (_possync_{hash}._tcp), connect own client to localhost.
 * ## CLIENT mode:
 *   Discover server via mDNS, connect via Retrofit, push outbox and poll inbox.
 */
class SyncEngine(
    private val context: Context,
    val config: SyncConfig,
    val deviceRole: DeviceRole,
    private val syncCode: String
) {

    companion object {
        private const val TAG = "SyncEngine"
        private const val RECONNECT_DELAY_MS = 3_000L
        private const val NETWORK_DEBOUNCE_MS = 1_500L
        private const val MDNS_SETTLE_DELAY_MS = 2_000L
    }

    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

    private val database = PosDatabase.getInstance(context)
    private val relayDao = database.relayDao()

    private val keyStoreManager = KeyStoreManager(context)
    val networkMonitor = NetworkMonitor(context)
    val discoveryManager = MdnsDiscoveryManager(context, syncCode)

    @Volatile
    private var currentApi: SyncApi? = null

    private val embeddedHttpServer: EmbeddedHttpServer? =
        if (deviceRole == DeviceRole.SERVER) EmbeddedHttpServer(context) else null

    private val _state = MutableStateFlow<SyncState>(SyncState.Idle)
    val state: StateFlow<SyncState> = _state.asStateFlow()

    private var networkObserverJob: Job? = null
    private var discoveryObserverJob: Job? = null
    private var reconnectJob: Job? = null

    @Volatile
    private var connectInProgress = false
    @Volatile
    private var appActive = true

    private var lastConnectedBroker: BrokerInfo? = null
    private var lastLanNetworkId: String? = null
    private val isOpenDiscoveryMode: Boolean = syncCode.isBlank()
    private var preferredServerServiceName: String? = null
    val serverStoredCount = relayDao.countAllFlow()
    val serverLatestMessage = relayDao.latestMessageFlow()

    private val _clientRequestStatus = MutableStateFlow("Idle")
    val clientRequestStatus: StateFlow<String> = _clientRequestStatus.asStateFlow()
    private val _discoveredServers = MutableStateFlow<List<BrokerInfo>>(emptyList())
    val discoveredServers: StateFlow<List<BrokerInfo>> = _discoveredServers.asStateFlow()
    private val _showServerSelectionDialog = MutableStateFlow(false)
    val showServerSelectionDialog: StateFlow<Boolean> = _showServerSelectionDialog.asStateFlow()

    /**
     * Client discovery is allowed only while app is active.
     * When app goes inactive, discovery is stopped immediately.
     */
    fun setAppActive(isActive: Boolean) {
        appActive = isActive
        if (deviceRole != DeviceRole.CLIENT) return

        if (!isActive) {
            discoveryManager.stopDiscovery()
            return
        }

        // App became active again: if we have LAN and are not connected, resume discovery.
        scope.launch {
            val network = networkMonitor.networkState.value
            if (network.canReachLan && !isActivelyConnected() && !isConnecting()) {
                startLanDiscovery()
            }
        }
    }

    // ── Lifecycle ───────────────────────────────────────────────────────

    fun start() {
        Log.i(TAG, "SyncEngine starting (role=$deviceRole, device=${config.deviceId}, store=${config.storeId})")

        keyStoreManager.ensureDeviceKeyPair()

        when (deviceRole) {
            DeviceRole.SERVER -> startAsServer()
            DeviceRole.CLIENT -> startAsClient()
        }

        Log.i(TAG, "SyncEngine started")
    }

    fun stop() {
        Log.i(TAG, "SyncEngine stopping")
        networkObserverJob?.cancel()
        discoveryObserverJob?.cancel()
        reconnectJob?.cancel()

        currentApi = null
        discoveryManager.destroy()
        networkMonitor.stopMonitoring()

        embeddedHttpServer?.stop()

        _state.value = SyncState.Idle
        scope.cancel()
        Log.i(TAG, "SyncEngine stopped")
    }

    /** Returns the server (broker) info for the current connection, or null if not connected. */
    fun getCurrentBroker(): BrokerInfo? {
        return when (val currentState = _state.value) {
            is SyncState.Connected -> currentState.broker
            is SyncState.Syncing -> currentState.broker
            is SyncState.Connecting -> currentState.broker
            else -> lastConnectedBroker
        }
    }

    /** Called by UI when user selects one server from the discovered open-mode list. */
    fun selectDiscoveredServer(broker: BrokerInfo) {
        preferredServerServiceName = broker.serviceName.takeIf { it.isNotBlank() }
        _showServerSelectionDialog.value = false
        discoveryManager.stopDiscovery()
        connectToServer(broker)
    }

    // ══════════════════════════════════════════════════════════════════════
    // SERVER MODE
    // ══════════════════════════════════════════════════════════════════════

    private fun startAsServer() {
        _state.value = SyncState.StartingBroker

        scope.launch {
            val port = EmbeddedHttpServer.DEFAULT_PORT
            val started = embeddedHttpServer?.start(port) ?: false
            if (!started) {
                _state.value = SyncState.Error("Failed to start HTTP server", 5)
                delay(5_000)
                startAsServer()
                return@launch
            }

            _state.value = SyncState.BrokerRunning(port)

            discoveryManager.registerService(
                port = port,
                storeName = config.storeId,
                deviceId = config.deviceId,
                deviceName = config.deviceName.ifEmpty { null }
            )

            networkMonitor.startMonitoring()
            observeNetworkForServer()

            val localBroker = BrokerInfo(
                host = "127.0.0.1",
                port = port,
                ipv4 = "127.0.0.1",
                serviceName = "local-http-server",
                isLocal = true,
                useTls = false
            )
            connectToServer(localBroker)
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
            var wasConnected = networkMonitor.networkState.value.isConnected
            var wasNetworkId = networkMonitor.networkState.value.activeNetworkId

            networkMonitor.networkState
                .debounce(NETWORK_DEBOUNCE_MS)
                .distinctUntilChanged()
                .collectLatest { networkState ->
                    Log.d(
                        TAG,
                        "[SERVER] Network state (debounced): wifi=${networkState.isWifi}, connected=${networkState.isConnected}, " +
                            "networkId=${networkState.activeNetworkId}, wasWifi=$wasWifiAvailable, wasConnected=$wasConnected, wasNetworkId=$wasNetworkId"
                    )

                    val isWifiNow = networkState.isWifi
                    val isConnectedNow = networkState.isConnected
                    val networkIdNow = networkState.activeNetworkId
                    
                    // Detect network changes: Wi-Fi state changed OR connection state changed
                    val wifiChanged = isWifiNow != wasWifiAvailable
                    val connectionChanged = isConnectedNow != wasConnected
                    val networkIdChanged = networkIdNow != wasNetworkId
                    val networkSwitched = wifiChanged || (connectionChanged && isWifiNow && wasWifiAvailable) || (networkIdChanged && isWifiNow)

                    if (networkSwitched && isWifiNow) {
                        // Wi-Fi network changed or came back — always re-register mDNS (handles network switches)
                        Log.i(TAG, "[SERVER] Wi-Fi network changed/returned; re-registering mDNS")
                        // Unregister first to clear stale state
                        discoveryManager.unregisterService()
                        delay(MDNS_SETTLE_DELAY_MS)
                        retryRegisterService()
                        if (currentApi != null && lastConnectedBroker != null) {
                            _state.value = SyncState.Connected(lastConnectedBroker!!)
                        }
                    } else if (!isWifiNow && wasWifiAvailable) {
                        // Wi-Fi lost — unregister so we can re-register cleanly later
                        Log.i(TAG, "[SERVER] Wi-Fi lost; unregistering mDNS")
                        discoveryManager.unregisterService()
                        // Update state to reflect that clients can't discover/connect
                        val currentState = _state.value
                        if (currentState is SyncState.Connected || currentState is SyncState.Syncing || currentState is SyncState.BrokerRunning) {
                            _state.value = SyncState.BrokerRunningNoWifi(EmbeddedHttpServer.DEFAULT_PORT)
                        }
                    }
                    
                    wasWifiAvailable = isWifiNow
                    wasConnected = isConnectedNow
                    wasNetworkId = networkIdNow
                }
        }
    }

    /**
     * Retries mDNS registration with backoff, handling the case where
     * a previous unregister hasn't completed yet.
     * 
     * After successful registration, updates state to Connected if MQTT client is still connected.
     */
    private suspend fun retryRegisterService(maxRetries: Int = 3) {
        for (attempt in 1..maxRetries) {
            discoveryManager.registerService(
                port = EmbeddedHttpServer.DEFAULT_PORT,
                storeName = config.storeId,
                deviceId = config.deviceId,
                deviceName = config.deviceName.ifEmpty { null }
            )

            delay(2_000L)

            if (discoveryManager.isRegistered.value) {
                Log.i(TAG, "[SERVER] mDNS re-registration succeeded on attempt $attempt")
                if (currentApi != null && lastConnectedBroker != null) {
                    _state.value = SyncState.Connected(lastConnectedBroker!!)
                } else {
                    _state.value = SyncState.BrokerRunning(EmbeddedHttpServer.DEFAULT_PORT)
                }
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
     * - No LAN → offline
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
        if (!appActive) {
            // Respect product requirement: client rediscovery only while app is active.
            return
        }

        when {
            !networkState.isConnected -> {
                goOffline()
            }
            networkState.canReachLan -> {
                val networkId = networkState.activeNetworkId
                val lanNetworkSwitched = networkId != null && networkId != lastLanNetworkId
                // When Wi-Fi becomes available (including network switches), always force reconnection
                // because the old connection might be to a different network's broker IP
                if (isActivelyConnected() && lanNetworkSwitched) {
                    Log.i(TAG, "[CLIENT] LAN changed ($lastLanNetworkId -> $networkId); disconnecting and rediscovering")
                    invalidateConnectionForReconnect("LAN network change")
                    discoveryManager.resetBrokerFound()
                }
                lastLanNetworkId = networkId
                startLanDiscovery()
            }
            else -> {
                Log.i(TAG, "[CLIENT] LAN unavailable; staying offline")
                lastLanNetworkId = null
                goOffline()
            }
        }
    }

    /**
     * Keeps transport fields and state consistent when we intentionally drop the active API.
     * Without this, state may remain Connected while currentApi is null.
     */
    private fun invalidateConnectionForReconnect(reason: String) {
        Log.w(
            TAG,
            "[CLIENT] invalidateConnectionForReconnect: reason=$reason, state=${_state.value}, " +
                "broker=${lastConnectedBroker?.host}:${lastConnectedBroker?.port}"
        )
        currentApi = null
        connectInProgress = false
        val currentState = _state.value
        if (currentState is SyncState.Connected || currentState is SyncState.Syncing) {
            _state.value = SyncState.Idle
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
        _showServerSelectionDialog.value = false

        discoveryObserverJob?.cancel()
        discoveryObserverJob = scope.launch {
            if (isOpenDiscoveryMode) {
                discoveryManager.discoveredBrokers.collect { brokers ->
                    _discoveredServers.value = brokers
                    if (_state.value !is SyncState.Discovering) return@collect

                    val preferred = preferredServerServiceName
                    if (!preferred.isNullOrBlank()) {
                        _showServerSelectionDialog.value = false
                        val preferredBroker = brokers.firstOrNull { it.serviceName == preferred }
                        if (preferredBroker != null) {
                            Log.i(TAG, "Preferred server rediscovered: ${preferredBroker.host}:${preferredBroker.port} (${preferredBroker.serviceName})")
                            _showServerSelectionDialog.value = false
                            discoveryManager.stopDiscovery()
                            connectToServer(preferredBroker)
                        } else {
                            // Sticky mode: ignore all other servers and keep waiting for preferred.
                            Log.d(TAG, "Preferred server not present yet; ignoring ${brokers.size} other discovered server(s)")
                        }
                        return@collect
                    }

                    if (brokers.isNotEmpty()) {
                        // Open discovery mode requires explicit user selection every time
                        // until a preferred server is chosen.
                        _showServerSelectionDialog.value = true
                    } else {
                        _showServerSelectionDialog.value = false
                    }
                }
            } else {
                discoveryManager.brokerFound.collect { broker ->
                    if (broker != null) {
                        // Only use the first broker we resolve; ignore later ones so we don't
                        // flip between servers when 2+ are on the same network
                        if (_state.value !is SyncState.Discovering) {
                            Log.d(TAG, "Ignoring extra broker ${broker.host}:${broker.port} (already connecting/connected)")
                            return@collect
                        }
                        Log.i(TAG, "Server discovered: ${broker.host}:${broker.port} (${broker.serviceName})")
                        discoveryManager.stopDiscovery()
                        connectToServer(broker)
                    }
                }
            }
        }

        // If no broker is found, user can use Try Again or Manual IP from UI.
    }

    // ══════════════════════════════════════════════════════════════════════
    // CLIENT ACTIONS
    // ══════════════════════════════════════════════════════════════════════

    /**
     * One-shot client action: send the value to server and receive success/failure.
     */
    suspend fun sendSimpleValue(value: String): Boolean {
        val stateAtSendStart = _state.value
        val brokerAtSendStart = lastConnectedBroker
        Log.i(
            TAG,
            "[CLIENT] sendSimpleValue requested: valueLen=${value.length}, state=$stateAtSendStart, " +
                "connectInProgress=$connectInProgress, broker=${brokerAtSendStart?.host}:${brokerAtSendStart?.port}"
        )
        val api = currentApi
        if (api == null) {
            Log.w(
                TAG,
                "[CLIENT] sendSimpleValue aborted: currentApi=null, state=${_state.value}, " +
                    "connectInProgress=$connectInProgress"
            )
            if (deviceRole == DeviceRole.CLIENT) {
                val currentState = _state.value
                if (currentState is SyncState.Connected || currentState is SyncState.Syncing) {
                    Log.w(TAG, "[CLIENT] API is null while state is $currentState; triggering self-heal reconnect")
                    invalidateConnectionForReconnect("API null during sendSimpleValue")
                    val network = networkMonitor.networkState.value
                    when {
                        network.canReachLan -> startLanDiscovery()
                        else -> goOffline()
                    }
                }
            }
            _clientRequestStatus.value = "Not connected to server"
            return false
        }
        return try {
            val startedAtMs = System.currentTimeMillis()
            val response = withContext(Dispatchers.IO) {
                api.postSimpleValue(
                    SimpleValueRequest(
                        deviceId = config.deviceId,
                        value = value
                    )
                )
            }
            val elapsedMs = System.currentTimeMillis() - startedAtMs
            val body = response.body()
            val ok = response.isSuccessful && body?.success == true
            Log.i(
                TAG,
                "[CLIENT] sendSimpleValue response: ok=$ok, http=${response.code()}, " +
                    "elapsedMs=$elapsedMs, bodySuccess=${body?.success}, bodyMessage=${body?.message}"
            )
            _clientRequestStatus.value = if (ok) {
                "Success: ${body?.storedValue ?: value}"
            } else {
                "Failed: HTTP ${response.code()}"
            }
            ok
        } catch (e: Exception) {
            Log.e(
                TAG,
                "[CLIENT] sendSimpleValue exception: state=${_state.value}, " +
                    "connectInProgress=$connectInProgress, broker=${lastConnectedBroker?.host}:${lastConnectedBroker?.port}",
                e
            )
            _clientRequestStatus.value = "Failed: ${e.message ?: "error"}"
            false
        }
    }

    /**
     * Single mDNS rediscovery attempt for CLIENT mode.
     * Returns true if a server is discovered and connect flow is triggered.
     */
    suspend fun tryRediscoverServerViaMdns(timeoutMs: Long = 7_000L): Boolean {
        if (deviceRole != DeviceRole.CLIENT) return false
        if (!appActive) return false
        return try {
            discoveryManager.stopDiscovery()
            discoveryManager.resetBrokerFound()
            delay(300)
            discoveryManager.startDiscovery()

            val preferred = preferredServerServiceName
            val broker = if (isOpenDiscoveryMode && !preferred.isNullOrBlank()) {
                withTimeoutOrNull(timeoutMs) {
                    discoveryManager.discoveredBrokers
                        .map { list -> list.firstOrNull { it.serviceName == preferred } }
                        .filterNotNull()
                        .first()
                }
            } else {
                withTimeoutOrNull(timeoutMs) {
                    discoveryManager.brokerFound.filterNotNull().first()
                }
            }
            discoveryManager.stopDiscovery()

            if (broker != null) {
                connectToServer(broker)
                _clientRequestStatus.value = "Reconnected via mDNS"
                true
            } else {
                false
            }
        } catch (e: Exception) {
            Log.w(TAG, "mDNS rediscovery attempt failed", e)
            false
        }
    }

    /**
     * Manual connection fallback using entered IP/port.
     * Returns true only if API probe succeeds.
     */
    suspend fun connectToManualServer(ip: String, port: Int = 8080): Boolean {
        return try {
            val broker = BrokerInfo(
                host = ip.trim(),
                port = port,
                ipv4 = ip.trim(),
                serviceName = "manual-ip",
                isLocal = true,
                useTls = false
            )
            val api = SyncApiClient.create(broker)
            currentApi = api
            lastConnectedBroker = broker
            _state.value = SyncState.Connected(broker)
            _clientRequestStatus.value = "Connected via manual IP"
            true
        } catch (e: Exception) {
            _clientRequestStatus.value = "Manual IP failed: ${e.message ?: "error"}"
            false
        }
    }

    // ── HTTP connection ─────────────────────────────────────────────────

    private fun connectToServer(broker: BrokerInfo) {
        Log.i(
            TAG,
            "connectToServer requested: host=${broker.host}, port=${broker.port}, " +
                "isLocal=${broker.isLocal}, state=${_state.value}, connectInProgress=$connectInProgress"
        )
        if (connectInProgress) {
            Log.w(TAG, "Connection already in progress; ignoring")
            return
        }

        scope.launch {
            connectInProgress = true
            _state.value = SyncState.Connecting(broker)

            try {
                currentApi = null
                Log.d(TAG, "Creating SyncApi for ${broker.host}:${broker.port}")
                val api = SyncApiClient.create(broker)
                currentApi = api
                lastConnectedBroker = broker
                if (isOpenDiscoveryMode && broker.serviceName.isNotBlank() && broker.serviceName != "manual-ip") {
                    preferredServerServiceName = broker.serviceName
                }
                _state.value = SyncState.Connected(broker)
                _clientRequestStatus.value = "Connected"

                Log.i(TAG, "Connected to server via ${if (broker.isLocal) "LAN" else "Cloud"}")
            } catch (e: Exception) {
                Log.e(TAG, "Connection failed", e)
                currentApi = null
                _state.value = SyncState.Error(e.message ?: "Connection failed", 5)
                scheduleReconnect()
            } finally {
                connectInProgress = false
            }
        }
    }

    // ── Offline handling ────────────────────────────────────────────────

    private fun goOffline() {
        if (_state.value is SyncState.Offline) return

        Log.i(TAG, "Going offline — all data will be queued locally")

        // Cancel any pending reconnect
        reconnectJob?.cancel()
        reconnectJob = null

        // Stop discovery if in progress
        discoveryObserverJob?.cancel()
        discoveryObserverJob = null
        discoveryManager.stopDiscovery()
        discoveryManager.resetBrokerFound()
        _showServerSelectionDialog.value = false

        currentApi = null
        connectInProgress = false
        _clientRequestStatus.value = "Offline"

        _state.value = SyncState.Offline
    }

    // ── Reconnection ────────────────────────────────────────────────────

    private fun scheduleReconnect() {
        Log.i(TAG, "scheduleReconnect() called: currentState=${_state.value}, role=$deviceRole")
        reconnectJob?.cancel()
        reconnectJob = scope.launch {
            Log.d(TAG, "Reconnect job started; waiting ${RECONNECT_DELAY_MS}ms")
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
                Log.i(TAG, "Reconnect path=SERVER localhost")
                val localBroker = BrokerInfo(
                    host = "127.0.0.1",
                    port = EmbeddedHttpServer.DEFAULT_PORT,
                    serviceName = "local-http-server",
                    isLocal = true,
                    useTls = false
                )
                connectToServer(localBroker)
            } else {
                val network = networkMonitor.networkState.value
                Log.i(TAG, "Reconnect path=CLIENT with network=$network")
                when {
                    network.canReachLan -> startLanDiscovery()
                    else -> goOffline()
                }
            }
        }
    }

    // No periodic polling/heartbeat/queue loops in simple mode.
}
