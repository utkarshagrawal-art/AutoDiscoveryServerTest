package com.example.autodiscoveryservertest.discovery

import android.content.Context
import android.net.nsd.NsdManager
import android.net.nsd.NsdServiceInfo
import android.os.Build
import android.util.Log
import kotlinx.coroutines.flow.MutableStateFlow
import java.security.MessageDigest
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow

/**
 * Discovers MQTT broker(s) on the local network using mDNS / DNS-SD
 * via Android's [NsdManager].
 *
 * Service type is derived from the sync code via a one-way hash:
 * `_possync_{hash(syncCode)}._tcp.` so the sync code is never broadcast.
 * Only devices that enter the same sync code compute the same hash and discover each other.
 * The discovered service is an HTTP API server (Ktor); port is the HTTP port (e.g. 8080).
 *
 * Lifecycle:
 *   1. Call [startDiscovery] when Wi-Fi is available (CLIENT mode).
 *   2. Observe [brokerFound] for discovered endpoints.
 *   3. Call [stopDiscovery] when no longer needed or Wi-Fi is lost.
 *
 * For SERVER mode:
 *   1. Call [registerService] to advertise the embedded HTTP server.
 *   2. Call [unregisterService] on shutdown.
 */
class MdnsDiscoveryManager(
    private val context: Context,
    private val syncCode: String
) {

    companion object {
        private const val TAG = "MdnsDiscovery"
        private const val SECURE_SERVICE_PREFIX = "pos-broker"
        private const val OPEN_SERVICE_PREFIX = "pos-open-server"
        private const val OPEN_SERVICE_TYPE = "_possync_open._tcp."
        /** Node Bonjour: type 'http' → _http._tcp.; name PetPooja-${hostname}; txt app: 'petpooja' */
        private const val PETPOOJA_HTTP_SERVICE_TYPE = "_http._tcp."
        private const val PETPOOJA_NAME_PREFIX = "PetPooja-"
        private const val PETPOOJA_TXT_APP = "petpooja"

        /** Builds DNS-SD service type from a one-way hash of the sync code so it is not broadcast. */
        fun serviceTypeForSyncCode(syncCode: String): String {
            val normalized = syncCode.trim().lowercase().ifEmpty { "default" }
            val digest = MessageDigest.getInstance("SHA-256").digest(normalized.toByteArray(Charsets.UTF_8))
            val hex = digest.joinToString("") { "%02x".format(it) }.take(32) // 32-char hex fits DNS label
            return "_possync_$hex._tcp."
        }
    }

    private val isOpenDiscoveryMode: Boolean = syncCode.isBlank()
    /** In open mode we discover Node PetPooja servers (_http._tcp.); otherwise hashed _possync_ type. */
    private val serviceType: String =
        if (isOpenDiscoveryMode) PETPOOJA_HTTP_SERVICE_TYPE else serviceTypeForSyncCode(syncCode)
    private val servicePrefix: String =
        if (isOpenDiscoveryMode) OPEN_SERVICE_PREFIX else SECURE_SERVICE_PREFIX

    private val nsdManager: NsdManager = context.getSystemService(Context.NSD_SERVICE) as NsdManager

    private var discoveryListener: NsdManager.DiscoveryListener? = null
    private var registrationListener: NsdManager.RegistrationListener? = null

    private val _brokerFound = MutableStateFlow<BrokerInfo?>(null)
    val brokerFound: StateFlow<BrokerInfo?> = _brokerFound.asStateFlow()
    private val _discoveredBrokers = MutableStateFlow<List<BrokerInfo>>(emptyList())
    val discoveredBrokers: StateFlow<List<BrokerInfo>> = _discoveredBrokers.asStateFlow()

    private val _isDiscovering = MutableStateFlow(false)
    val isDiscovering: StateFlow<Boolean> = _isDiscovering.asStateFlow()

    private val _isRegistered = MutableStateFlow(false)
    val isRegistered: StateFlow<Boolean> = _isRegistered.asStateFlow()

    // Track NSD operation state to prevent timing conflicts
    @Volatile
    private var pendingDiscoveryStop = false
    @Volatile
    private var pendingUnregister = false

    // ── Discovery (Client side) ─────────────────────────────────────────

    /**
     * Starts mDNS discovery for MQTT brokers.
     *
     * IMPORTANT: Resets [brokerFound] to null before starting so that
     * collectors don't pick up a stale cached value from a previous session.
     */
    fun startDiscovery() {
        if (_isDiscovering.value || pendingDiscoveryStop) {
            Log.d(TAG, "Discovery already running or pending stop; skipping")
            return
        }

        // Reset the cached broker so collectors wait for a fresh discovery
        _brokerFound.value = null
        _discoveredBrokers.value = emptyList()

        val listener = object : NsdManager.DiscoveryListener {
            override fun onDiscoveryStarted(serviceType: String) {
                Log.i(TAG, "mDNS discovery started for $serviceType")
                _isDiscovering.value = true
            }

            override fun onServiceFound(serviceInfo: NsdServiceInfo) {
                Log.d(TAG, "Service found: ${serviceInfo.serviceName} (${serviceInfo.serviceType})")
                val accept = if (isOpenDiscoveryMode) {
                    serviceInfo.serviceName.startsWith(PETPOOJA_NAME_PREFIX, ignoreCase = true)
                } else {
                    serviceInfo.serviceName.startsWith(servicePrefix)
                }
                if (accept) resolveService(serviceInfo)
            }

            override fun onServiceLost(serviceInfo: NsdServiceInfo) {
                Log.w(TAG, "Service lost: ${serviceInfo.serviceName}")
                val current = _brokerFound.value
                if (current != null && current.serviceName == serviceInfo.serviceName) {
                    _brokerFound.value = null
                }
                _discoveredBrokers.value =
                    _discoveredBrokers.value.filterNot { it.serviceName == serviceInfo.serviceName }
            }

            override fun onDiscoveryStopped(serviceType: String) {
                Log.i(TAG, "mDNS discovery stopped")
                _isDiscovering.value = false
                pendingDiscoveryStop = false
            }

            override fun onStartDiscoveryFailed(serviceType: String, errorCode: Int) {
                Log.e(TAG, "Discovery start failed: error=$errorCode")
                _isDiscovering.value = false
                pendingDiscoveryStop = false
                discoveryListener = null
            }

            override fun onStopDiscoveryFailed(serviceType: String, errorCode: Int) {
                Log.e(TAG, "Discovery stop failed: error=$errorCode")
                pendingDiscoveryStop = false
            }
        }

        discoveryListener = listener
        try {
            nsdManager.discoverServices(serviceType, NsdManager.PROTOCOL_DNS_SD, listener)
        } catch (e: Exception) {
            Log.e(TAG, "Failed to start mDNS discovery", e)
            _isDiscovering.value = false
            discoveryListener = null
        }
    }

    fun stopDiscovery() {
        discoveryListener?.let { listener ->
            try {
                pendingDiscoveryStop = true
                nsdManager.stopServiceDiscovery(listener)
            } catch (e: Exception) {
                Log.w(TAG, "Error stopping discovery (may already be stopped)", e)
                pendingDiscoveryStop = false
            }
            discoveryListener = null
        }
        _isDiscovering.value = false
    }

    /** Resets the discovered broker to null so a fresh discovery cycle is required. */
    fun resetBrokerFound() {
        _brokerFound.value = null
        _discoveredBrokers.value = emptyList()
    }

    private fun resolveService(serviceInfo: NsdServiceInfo) {
        nsdManager.resolveService(serviceInfo, object : NsdManager.ResolveListener {
            override fun onResolveFailed(info: NsdServiceInfo, errorCode: Int) {
                Log.e(TAG, "Resolve failed for ${info.serviceName}: error=$errorCode")
            }

            override fun onServiceResolved(info: NsdServiceInfo) {
                val host = info.host?.hostAddress ?: return
                val port = info.port
                val serverDeviceName =
                    try {
                        info.attributes?.get("device_name")?.let { String(it, Charsets.UTF_8) }
                    } catch (_: Exception) { null }
                Log.i(TAG, "Broker resolved: $host:$port (${info.serviceName}), deviceName=$serverDeviceName")

                if (isOpenDiscoveryMode) {
                    val name = info.serviceName
                    if (!name.startsWith(PETPOOJA_NAME_PREFIX, ignoreCase = true)) return
                    val appTxt = try {
                        info.attributes?.get("app")?.let { String(it, Charsets.UTF_8).lowercase() }
                    } catch (_: Exception) { null }
                    if (appTxt != null && appTxt != PETPOOJA_TXT_APP) return
                }

                val isTls = port == 8883
                val displayName = serverDeviceName ?: info.serviceName

                val brokerInfo = BrokerInfo(
                    host = host,
                    port = port,
                    serviceName = info.serviceName,
                    serverDeviceName = displayName,
                    isLocal = true,
                    useTls = isTls
                )
                _brokerFound.value = brokerInfo
                val mutable = _discoveredBrokers.value.toMutableList()
                val existingIndex = mutable.indexOfFirst { it.serviceName == brokerInfo.serviceName }
                if (existingIndex >= 0) {
                    mutable[existingIndex] = brokerInfo
                } else {
                    mutable.add(brokerInfo)
                }
                _discoveredBrokers.value = mutable
            }
        })
    }

    // ── Service Registration (Server side / embedded broker) ────────────

    /**
     * Advertises an MQTT broker on this device via mDNS.
     * Uses a unique name per device (pos-broker-{storeName}-{deviceId}) so that
     * multiple servers on the same network do not conflict; clients discover all
     * and connect to the first one resolved.
     *
     * Safe to call multiple times — subsequent calls are no-ops if already registered
     * or if an unregister is in progress.
     */
    fun registerService(port: Int, storeName: String = "store1", deviceId: String? = null, deviceName: String? = null) {
        if (_isRegistered.value) {
            Log.d(TAG, "Service already registered; skipping")
            return
        }

        if (pendingUnregister) {
            Log.d(TAG, "Unregister still in progress; deferring registration")
            return
        }

        // Unique name per device so 2+ servers on same network both advertise without conflict
        val suffix = deviceId?.take(12)?.replace(Regex("[^a-zA-Z0-9-]"), "") ?: "main"
        val serviceName = "$servicePrefix-$storeName-$suffix"

        val serviceInfo = NsdServiceInfo().apply {
            this.serviceName = serviceName
            this.serviceType = this@MdnsDiscoveryManager.serviceType
            setPort(port)
            if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q && !deviceName.isNullOrBlank()) {
                try {
                    setAttribute("device_name", deviceName)
                } catch (_: Exception) { }
            }
        }

        val listener = object : NsdManager.RegistrationListener {
            override fun onServiceRegistered(info: NsdServiceInfo) {
                Log.i(TAG, "Service registered: ${info.serviceName}")
                _isRegistered.value = true
            }

            override fun onRegistrationFailed(info: NsdServiceInfo, errorCode: Int) {
                Log.e(TAG, "Registration failed: error=$errorCode")
                _isRegistered.value = false
                registrationListener = null
            }

            override fun onServiceUnregistered(info: NsdServiceInfo) {
                Log.i(TAG, "Service unregistered: ${info.serviceName}")
                _isRegistered.value = false
                pendingUnregister = false
                registrationListener = null
            }

            override fun onUnregistrationFailed(info: NsdServiceInfo, errorCode: Int) {
                Log.e(TAG, "Unregistration failed: error=$errorCode")
                _isRegistered.value = false
                pendingUnregister = false
            }
        }

        registrationListener = listener
        try {
            nsdManager.registerService(serviceInfo, NsdManager.PROTOCOL_DNS_SD, listener)
        } catch (e: Exception) {
            Log.e(TAG, "Failed to register service", e)
            _isRegistered.value = false
            registrationListener = null
        }
    }

    fun unregisterService() {
        registrationListener?.let { listener ->
            try {
                pendingUnregister = true
                nsdManager.unregisterService(listener)
            } catch (e: Exception) {
                Log.w(TAG, "Error unregistering service", e)
                pendingUnregister = false
                registrationListener = null
            }
        }
        _isRegistered.value = false
    }

    /** Cleans up all NSD resources. */
    fun destroy() {
        stopDiscovery()
        unregisterService()
    }
}
