package com.example.autodiscoveryservertest

import android.app.Application
import android.os.Build
import android.provider.Settings
import android.util.Log
import com.example.autodiscoveryservertest.config.DeviceRole
import com.example.autodiscoveryservertest.config.RoleManager
import com.example.autodiscoveryservertest.config.SyncConfig
import com.example.autodiscoveryservertest.data.db.PosDatabase
import com.example.autodiscoveryservertest.security.KeyStoreManager
import com.example.autodiscoveryservertest.sync.SyncEngine
import com.example.autodiscoveryservertest.sync.SyncForegroundService

/**
 * Application entry point.
 *
 * On first launch, no role is set, so [syncEngine] remains null until the
 * user selects SERVER or CLIENT in MainActivity's role-selection screen.
 * Once a role is selected, [initializeSyncEngine] creates and starts the
 * engine, then starts the foreground service.
 *
 * On subsequent launches, the persisted role is loaded automatically and
 * the engine starts immediately in [onCreate].
 */
class PosApplication : Application() {

    companion object {
        private const val TAG = "PosApplication"

        // ── Configuration ───────────────────────────────────────────────
        private const val STORE_ID = "store1"
        private const val CLOUD_SERVER_URL = "" // e.g. "http://sync.example.com:8080"
    }

    lateinit var roleManager: RoleManager
        private set

    var syncEngine: SyncEngine? = null
        private set

    override fun onCreate() {
        super.onCreate()
        Log.i(TAG, "POS Application starting")

        roleManager = RoleManager(this)

        // If role was already set (with sync code or skip mode), initialize immediately.
        val savedSyncCode = roleManager.getSyncCode()
        val savedRole = roleManager.getRole()
        val skipSyncCode = roleManager.isSyncCodeSkipped()
        if (savedRole != null && (skipSyncCode || !savedSyncCode.isNullOrBlank())) {
            initializeSyncEngine(savedRole, savedSyncCode.orEmpty(), skipSyncCode)
        } else {
            Log.i(TAG, "No sync code or role set — waiting for user input")
        }
    }

    /**
     * Called after the user enters sync code and picks a role (first launch) or automatically
     * on subsequent launches. Creates the [SyncEngine] and starts it.
     * Foreground service is enabled only for SERVER role.
     * Only devices with the same sync code discover each other (service type _possync_{hash}._tcp).
     */
    fun initializeSyncEngine(role: DeviceRole, syncCode: String, skipSyncCode: Boolean = false) {
        if (syncEngine != null) {
            Log.w(TAG, "SyncEngine already initialized")
            return
        }

        roleManager.setRole(role)
        roleManager.setSyncCode(syncCode)
        roleManager.setSyncCodeSkipped(skipSyncCode)

        val keyStoreManager = KeyStoreManager(this)
        val deviceId = keyStoreManager.getDeviceId()
        val deviceName = getDeviceName()

        val config = SyncConfig(
            deviceId = deviceId,
            storeId = STORE_ID,
            deviceName = deviceName,
            cloudServerUrl = CLOUD_SERVER_URL
        )

        syncEngine = SyncEngine(context = this, config = config, deviceRole = role, syncCode = syncCode)
        syncEngine?.start()

        if (role == DeviceRole.SERVER) {
            SyncForegroundService.start(this)
        } else {
            // Explicitly ensure no FGS is running for client role.
            SyncForegroundService.stop(this)
        }

        Log.i(
            TAG,
            "POS Application started (role=$role, skipSyncCode=$skipSyncCode, syncCode=$syncCode, device=$deviceId, name=$deviceName, store=$STORE_ID)"
        )
    }

    /**
     * Full reset so app behaves like fresh install:
     * - stop engine/service
     * - clear role + sync code
     * - clear device identity (prefs + keystore alias)
     * - wipe local database
     */
    fun resetToFreshInstall() {
        try {
            syncEngine?.stop()
        } catch (_: Exception) { }
        syncEngine = null
        SyncForegroundService.stop(this)

        roleManager.clearAll()
        KeyStoreManager(this).clearDeviceIdentity()
        PosDatabase.reset(this)

        Log.i(TAG, "Application reset to fresh-install state")
    }

    private fun getDeviceName(): String {
        return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.S) {
            Settings.Global.getString(contentResolver, Settings.Global.DEVICE_NAME)
                ?.takeIf { it.isNotBlank() } ?: Build.MODEL
        } else {
            Build.MODEL
        }
    }

    override fun onTerminate() {
        super.onTerminate()
        syncEngine?.stop()
    }
}


