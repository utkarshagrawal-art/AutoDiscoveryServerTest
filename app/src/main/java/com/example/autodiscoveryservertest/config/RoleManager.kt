package com.example.autodiscoveryservertest.config

import android.content.Context
import android.content.SharedPreferences

/**
 * Persists the device role selection (SERVER or CLIENT) in SharedPreferences.
 *
 * The role is selected once during first launch and never changes unless
 * the user explicitly resets it (or the app data is cleared).
 */
class RoleManager(context: Context) {

    companion object {
        private const val PREFS_NAME = "pos_role_prefs"
        private const val KEY_DEVICE_ROLE = "device_role"
    }

    private val prefs: SharedPreferences =
        context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)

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

    /** True if the user has already selected a role. */
    fun isRoleSet(): Boolean = prefs.contains(KEY_DEVICE_ROLE)

    /** Clears the saved role (for testing / reprovisioning). */
    fun clearRole() {
        prefs.edit().remove(KEY_DEVICE_ROLE).apply()
    }
}
