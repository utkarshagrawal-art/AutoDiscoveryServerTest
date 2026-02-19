package com.example.autodiscoveryservertest

import android.app.Application
import android.os.Build
import android.provider.Settings
import android.util.Log
import com.example.autodiscoveryservertest.config.DeviceRole
import com.example.autodiscoveryservertest.config.RoleManager
import com.example.autodiscoveryservertest.mqtt.MqttConfig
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
        private const val CLOUD_BROKER_URL = "" // e.g. "broker.example.com"
        private const val CLOUD_BROKER_PORT = 8883
    }

    lateinit var roleManager: RoleManager
        private set

    var syncEngine: SyncEngine? = null
        private set

    override fun onCreate() {
        super.onCreate()
        Log.i(TAG, "POS Application starting")

        roleManager = RoleManager(this)

        // If role was already chosen, initialize immediately
        val savedRole = roleManager.getRole()
        if (savedRole != null) {
            initializeSyncEngine(savedRole)
        } else {
            Log.i(TAG, "No role set — waiting for user selection")
        }
    }

    /**
     * Called after the user picks a role (first launch) or automatically
     * on subsequent launches. Creates the [SyncEngine], starts it, and
     * launches the foreground service.
     */
    fun initializeSyncEngine(role: DeviceRole) {
        if (syncEngine != null) {
            Log.w(TAG, "SyncEngine already initialized")
            return
        }

        roleManager.setRole(role)

        val keyStoreManager = KeyStoreManager(this)
        val deviceId = keyStoreManager.getDeviceId()
        val deviceName = getDeviceName()

        val config = MqttConfig(
            clientId = "pos-$deviceId",
            storeId = STORE_ID,
            deviceId = deviceId,
            deviceName = deviceName,
            cloudBrokerUrl = CLOUD_BROKER_URL,
            cloudBrokerPort = CLOUD_BROKER_PORT,
            useTls = role == DeviceRole.CLIENT, // Clients use TLS; server connects to localhost
            useMtls = false,
            cleanSession = false,
            autoReconnect = false // Use single reconnection path via scheduleReconnect() to avoid race with connectionLost
        )

        syncEngine = SyncEngine(context = this, config = config, deviceRole = role)
        syncEngine?.start()

        SyncForegroundService.start(this)

        Log.i(TAG, "POS Application started (role=$role, device=$deviceId, name=$deviceName, store=$STORE_ID)")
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


