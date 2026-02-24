package com.example.autodiscoveryservertest.config

import android.content.Context
import android.content.SharedPreferences

/**
 * Persists the sync code and device role selection (SERVER or CLIENT) in SharedPreferences.
 *
 * Flow: user enters sync code first (same code on server and client), then selects role.
 * The sync code is used in mDNS service type (_mqtt_{sync_code}._tcp) so only devices
 * with the same code discover each other.
 */
class RoleManager(context: Context) {

    companion object {
        private const val PREFS_NAME = "pos_role_prefs"
        private const val KEY_DEVICE_ROLE = "device_role"
        private const val KEY_SYNC_CODE = "sync_code"
        private const val KEY_SKIP_SYNC_CODE = "skip_sync_code"
    }

    private val prefs: SharedPreferences =
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)

    /** Returns the saved sync code, or null if not set. */
    fun getSyncCode(): String? =
        prefs.getString(KEY_SYNC_CODE, null)?.takeIf { it.isNotBlank() }

    /** Persists the sync code (used for mDNS service type matching). */
    fun setSyncCode(syncCode: String) {
        prefs.edit().putString(KEY_SYNC_CODE, syncCode.trim()).apply()
    }

    /** Persists whether the device should use open discovery mode (no sync code). */
    fun setSyncCodeSkipped(skipped: Boolean) {
        prefs.edit().putBoolean(KEY_SKIP_SYNC_CODE, skipped).apply()
    }

    /** True when setup was done by explicitly skipping sync code. */
    fun isSyncCodeSkipped(): Boolean = prefs.getBoolean(KEY_SKIP_SYNC_CODE, false)

    /** Returns the saved role, or null if no role has been selected yet. */
    fun getRole(): DeviceRole? {
        val value = prefs.getString(KEY_DEVICE_ROLE, null) ?: return null
        return try {
            DeviceRole.valueOf(value)
        } catch (_: IllegalArgumentException) {
            null
        }
    }

    /** Persists the chosen role. */
    fun setRole(role: DeviceRole) {
        prefs.edit().putString(KEY_DEVICE_ROLE, role.name).apply()
    }


    /** Clears both sync code and role (full reset to show Sync Code screen again). */
    fun clearAll() {
        prefs.edit()
            .remove(KEY_DEVICE_ROLE)
            .remove(KEY_SYNC_CODE)
            .remove(KEY_SKIP_SYNC_CODE)
            .apply()
    }
}
