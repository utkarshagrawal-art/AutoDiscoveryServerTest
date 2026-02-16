package com.example.autodiscoveryservertest.config

/**
 * Defines how this Android device participates in the POS sync network.
 *
 * **SERVER** — The "main terminal". Runs an embedded MQTT broker (Moquette),
 *   advertises itself via mDNS, and also acts as an MQTT client to
 *   publish/subscribe its own data. There must be exactly ONE server
 *   per store LAN.
 *
 * **CLIENT** — A "POS terminal". Discovers the server via mDNS and
 *   connects as a standard MQTT client. Multiple clients can exist.
 *
 * The role is chosen once during first launch and persisted in
 * SharedPreferences by [RoleManager].
 */
enum class DeviceRole {
    SERVER,
    CLIENT
}
