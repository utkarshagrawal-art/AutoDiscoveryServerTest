package com.example.autodiscoveryservertest.discovery

/**
 * Describes a discovered (or configured) sync server endpoint (HTTP API).
 *
 * @property host      Primary IP address or hostname of the server (used for connections).
 * @property ipv4      Resolved IPv4 address when available (API 34+).
 * @property ipv6      Resolved IPv6 address when available (API 34+).
 * @property port      HTTP port (e.g. 8080 for Ktor).
 * @property serviceName  mDNS service instance name (e.g. "pos-broker-store42").
 * @property serverDeviceName  Server device name from mDNS TXT (when discovered via NSD).
 * @property isLocal   True if discovered on LAN via mDNS; false for cloud fallback.
 * @property useTls    Whether to use HTTPS (typically false for LAN).
 * @property useWebSocket  Unused (kept for compatibility).
 * @property discoveredAt  Timestamp for freshness comparison.
 */
data class BrokerInfo(
    val host: String,
    val port: Int,
    val ipv4: String? = null,
    val ipv6: String? = null,
    val serviceName: String = "",
    val serverDeviceName: String? = null,
    val isLocal: Boolean = true,
    val useTls: Boolean = true,
    val useWebSocket: Boolean = false,
    val discoveredAt: Long = System.currentTimeMillis()
)
