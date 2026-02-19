package com.example.autodiscoveryservertest.mqtt

/**
 * Immutable configuration for the POS MQTT connection.
 *
 * @property clientId           Unique MQTT client ID (typically "pos-{deviceId}").
 * @property storeId            POS store identifier — used as the root topic segment.
 * @property deviceId           Unique device identifier (from [KeyStoreManager]).
 * @property deviceName         Human-readable device name (for mDNS server advertisement).
 * @property cloudBrokerUrl     Cloud MQTT broker hostname for WAN fallback.
 * @property cloudBrokerPort    Cloud broker port (8883 for TLS, 443 for WSS).
 * @property useTls             Enable TLS (should always be true in production).
 * @property useMtls            Enable mutual TLS (device presents its certificate).
 * @property cleanSession       MQTT clean session flag. Must be FALSE for persistent sessions.
 * @property keepAliveInterval  Seconds between PINGREQ packets (broker detects dead clients).
 * @property connectionTimeout  Seconds to wait for CONNACK before failing.
 * @property maxInflight        Max in-flight QoS 1/2 messages (prevents broker overload).
 * @property autoReconnect      Paho's built-in auto-reconnect (we also have our own).
 */
data class MqttConfig(
    val clientId: String,
    val storeId: String,
    val deviceId: String,
    val deviceName: String = "",
    val cloudBrokerUrl: String = "",
    val cloudBrokerPort: Int = 8883,
    val useTls: Boolean = true,
    val useMtls: Boolean = false,
    val cleanSession: Boolean = false,
    val keepAliveInterval: Int = 30,
    val connectionTimeout: Int = 10,
    val maxInflight: Int = 100,
    val autoReconnect: Boolean = true
)
