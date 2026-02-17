package com.example.autodiscoveryservertest.sync

import com.example.autodiscoveryservertest.discovery.BrokerInfo

/**
 * Represents the current state of the POS sync engine.
 * Exposed as a StateFlow so the UI can show real-time status.
 */
sealed class SyncState {
    /** Engine initialized but not yet started. */
    data object Idle : SyncState()

    /** (SERVER) Embedded MQTT broker is starting. */
    data object StartingBroker : SyncState()

    /** (SERVER) Broker is running, mDNS advertised, connecting own client. */
    data class BrokerRunning(val port: Int) : SyncState()
    
    /** (SERVER) Broker is running but Wi-Fi is off; clients cannot discover or connect. */
    data class BrokerRunningNoWifi(val port: Int) : SyncState()

    /** (CLIENT) Searching for MQTT broker via mDNS on the local network. */
    data object Discovering : SyncState()

    /** Broker found; establishing secure MQTT connection. */
    data class Connecting(val broker: BrokerInfo) : SyncState()

    /** MQTT connection is live; subscriptions are active. */
    data class Connected(val broker: BrokerInfo) : SyncState()

    /** Connected and actively publishing queued outbox messages. */
    data class Syncing(val broker: BrokerInfo, val pendingCount: Int = 0) : SyncState()

    /** No network available; data is being queued locally. */
    data object Offline : SyncState()

    /** A recoverable error occurred; engine will retry automatically. */
    data class Error(val message: String, val retryInSeconds: Int = 0) : SyncState()

    /** Human-readable state for UI display. */
    fun displayName(): String = when (this) {
        is Idle -> "Idle"
        is StartingBroker -> "Starting broker..."
        is BrokerRunning -> "Broker running (port $port)"
        is BrokerRunningNoWifi -> "Broker running (Wi-Fi off)"
        is Discovering -> "Discovering broker..."
        is Connecting -> "Connecting to ${broker.host}:${broker.port}"
        is Connected -> "Connected (${if (broker.isLocal) "LAN" else "Cloud"})"
        is Syncing -> "Syncing ($pendingCount pending)"
        is Offline -> "Offline — queuing locally"
        is Error -> "Error: $message"
    }
}
