package com.example.autodiscoveryservertest.config

/**
 * Configuration for the POS sync layer (HTTP API).
 *
 * @property deviceId    Unique device identifier (from [KeyStoreManager]).
 * @property storeId     POS store identifier.
 * @property deviceName   Human-readable device name (for mDNS advertisement).
 * @property cloudServerUrl  Optional cloud server base URL for WAN fallback (e.g. "https://sync.example.com").
 */
data class SyncConfig(
    val deviceId: String,
    val storeId: String,
    val deviceName: String = "",
    val cloudServerUrl: String = ""
)
