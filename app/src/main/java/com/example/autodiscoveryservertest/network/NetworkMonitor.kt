package com.example.autodiscoveryservertest.network

import android.content.Context
import android.net.ConnectivityManager
import android.net.Network
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import android.util.Log
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow

/**
 * Describes the current network state relevant to POS sync decisions.
 */
data class NetworkState(
    /** Device has any network connectivity. */
    val isConnected: Boolean = false,
    /** Connected via Wi-Fi (LAN broker reachable). */
    val isWifi: Boolean = false,
    /** Network has validated internet access (cloud fallback possible). */
    val hasInternet: Boolean = false,
    /** Stable token for currently active network; changes when Wi-Fi network changes. */
    val activeNetworkId: String? = null
) {
    /** LAN broker is potentially reachable. */
    val canReachLan: Boolean get() = isConnected && isWifi
    /** Cloud broker is reachable. */
    val canReachCloud: Boolean get() = isConnected && hasInternet
}

/**
 * Real-time network state monitor using [ConnectivityManager.NetworkCallback].
 *
 * Emits [NetworkState] changes via a [StateFlow] so the SyncEngine can
 * react instantly to Wi-Fi drops / reconnects without polling.
 *
 * Only emits when the effective state actually changes (dedup at source),
 * so rapid Android callbacks for the same state don't trigger downstream reactions.
 *
 * Lifecycle:
 *   1. Call [startMonitoring] in Application.onCreate or Service.onCreate.
 *   2. Collect [networkState] in SyncEngine.
 *   3. Call [stopMonitoring] on teardown.
 */
class NetworkMonitor(context: Context) {

    companion object {
        private const val TAG = "NetworkMonitor"
    }

    private val connectivityManager: ConnectivityManager =
        context.getSystemService(Context.CONNECTIVITY_SERVICE) as ConnectivityManager

    private val _networkState = MutableStateFlow(evaluateCurrentState())
    val networkState: StateFlow<NetworkState> = _networkState.asStateFlow()

    private var callback: ConnectivityManager.NetworkCallback? = null

    fun startMonitoring() {
        if (callback != null) return

        val request = NetworkRequest.Builder()
            .addCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
            .build()

        val networkCallback = object : ConnectivityManager.NetworkCallback() {

            override fun onAvailable(network: Network) {
                Log.i(TAG, "Network available: $network")
                updateState()
            }

            override fun onLost(network: Network) {
                Log.w(TAG, "Network lost: $network")
                updateState()
            }

            override fun onCapabilitiesChanged(
                network: Network,
                capabilities: NetworkCapabilities
            ) {
                updateState()
            }
        }

        callback = networkCallback
        connectivityManager.registerNetworkCallback(request, networkCallback)

        updateState()
        Log.i(TAG, "Network monitoring started: ${_networkState.value}")
    }

    fun stopMonitoring() {
        callback?.let {
            try {
                connectivityManager.unregisterNetworkCallback(it)
            } catch (e: Exception) {
                Log.w(TAG, "Error unregistering network callback", e)
            }
            callback = null
        }
    }

    private fun updateState() {
        val newState = evaluateCurrentState()
        val oldState = _networkState.value

        // Only emit if the effective state actually changed
        if (newState != oldState) {
            Log.d(TAG, "State changed: $oldState -> $newState")
            _networkState.value = newState
        }
    }

    private fun evaluateCurrentState(): NetworkState {
        val activeNetwork = connectivityManager.activeNetwork
        val caps = activeNetwork?.let { connectivityManager.getNetworkCapabilities(it) }

        return if (caps == null) {
            NetworkState(isConnected = false, isWifi = false, hasInternet = false, activeNetworkId = null)
        } else {
            NetworkState(
                isConnected = true,
                isWifi = caps.hasTransport(NetworkCapabilities.TRANSPORT_WIFI),
                hasInternet = caps.hasCapability(NetworkCapabilities.NET_CAPABILITY_VALIDATED),
                activeNetworkId = activeNetwork?.toString()
            )
        }
    }
}
