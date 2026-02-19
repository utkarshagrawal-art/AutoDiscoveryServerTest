package com.example.autodiscoveryservertest.discovery

/**
 * Describes a discovered (or configured) MQTT broker endpoint.
 *
 * @property host      IP address or hostname of the broker.
 * @property port      TCP port (1883 plain, 8883 TLS, 8083/8084 WebSocket).
 * @property serviceName  mDNS service instance name (e.g. "pos-broker-store42").
 * @property serverDeviceName  Server device name from mDNS TXT (when discovered via NSD).
 * @property isLocal   True if discovered on LAN via mDNS; false for cloud fallback.
 * @property useTls    Whether to use TLS (should always be true in production).
 * @property useWebSocket  Whether to connect via WebSocket (WAN fallback).
 * @property discoveredAt  Timestamp for freshness comparison.
 */
data class BrokerInfo(
    val host: String,
    val port: Int,
    val serviceName: String = "",
    val serverDeviceName: String? = null,
    val isLocal: Boolean = true,
    val useTls: Boolean = true,
    val useWebSocket: Boolean = false,
    val discoveredAt: Long = System.currentTimeMillis()
)
