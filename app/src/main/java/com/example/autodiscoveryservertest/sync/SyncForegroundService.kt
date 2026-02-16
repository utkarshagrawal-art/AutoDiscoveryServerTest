package com.example.autodiscoveryservertest.sync

import android.app.Notification
import android.app.NotificationChannel
import android.app.NotificationManager
import android.app.PendingIntent
import android.app.Service
import android.content.Context
import android.content.Intent
import android.os.IBinder
import android.util.Log
import androidx.core.app.NotificationCompat
import com.example.autodiscoveryservertest.MainActivity
import com.example.autodiscoveryservertest.PosApplication
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch

/**
 * Android Foreground Service that keeps the [SyncEngine] alive.
 *
 * Why a foreground service?
 *   - Android kills background services aggressively after 1 minute.
 *   - POS devices must maintain MQTT connections indefinitely.
 *   - A persistent notification makes the OS treat us as important.
 *
 * The service does NOT own the SyncEngine — it gets it from [PosApplication].
 * This avoids lifecycle issues with multiple engine instances.
 *
 * Start this service from Application.onCreate or MainActivity.onCreate.
 * It self-manages START_STICKY to restart on OOM kills.
 */
class SyncForegroundService : Service() {

    companion object {
        private const val TAG = "SyncForegroundService"
        private const val CHANNEL_ID = "pos_sync_channel"
        private const val NOTIFICATION_ID = 1001

        fun start(context: Context) {
            val intent = Intent(context, SyncForegroundService::class.java)
            context.startForegroundService(intent)
        }

        fun stop(context: Context) {
            val intent = Intent(context, SyncForegroundService::class.java)
            context.stopService(intent)
        }
    }

    private val serviceScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private var stateObserverJob: Job? = null

    override fun onCreate() {
        super.onCreate()
        Log.i(TAG, "Service created")
        createNotificationChannel()
        startForeground(NOTIFICATION_ID, buildNotification("Initializing..."))
    }

    override fun onStartCommand(intent: Intent?, flags: Int, startId: Int): Int {
        Log.i(TAG, "Service started")

        val app = application as PosApplication
        val syncEngine = app.syncEngine

        if (syncEngine == null) {
            Log.w(TAG, "SyncEngine not initialized yet; waiting...")
            return START_STICKY
        }

        // Observe state changes and update notification
        stateObserverJob?.cancel()
        stateObserverJob = serviceScope.launch {
            syncEngine.state.collect { state ->
                val rolePrefix = if (syncEngine.deviceRole.name == "SERVER") "[S] " else "[C] "
                val notification = buildNotification(rolePrefix + state.displayName())
                val nm = getSystemService(NotificationManager::class.java)
                nm.notify(NOTIFICATION_ID, notification)
            }
        }

        // START_STICKY: OS will recreate the service if killed
        return START_STICKY
    }

    override fun onDestroy() {
        super.onDestroy()
        stateObserverJob?.cancel()
        serviceScope.cancel()
        Log.i(TAG, "Service destroyed")
    }

    override fun onBind(intent: Intent?): IBinder? = null

    // ── Notification ────────────────────────────────────────────────────

    private fun createNotificationChannel() {
        val channel = NotificationChannel(
            CHANNEL_ID,
            "POS Data Sync",
            NotificationManager.IMPORTANCE_LOW
        ).apply {
            description = "Keeps POS data synchronized across devices"
            setShowBadge(false)
        }
        val nm = getSystemService(NotificationManager::class.java)
        nm.createNotificationChannel(channel)
    }

    private fun buildNotification(statusText: String): Notification {
        val pendingIntent = PendingIntent.getActivity(
            this,
            0,
            Intent(this, MainActivity::class.java),
            PendingIntent.FLAG_IMMUTABLE or PendingIntent.FLAG_UPDATE_CURRENT
        )

        return NotificationCompat.Builder(this, CHANNEL_ID)
            .setContentTitle("POS Sync Active")
            .setContentText(statusText)
            .setSmallIcon(android.R.drawable.ic_popup_sync)
            .setOngoing(true)
            .setContentIntent(pendingIntent)
            .setCategory(NotificationCompat.CATEGORY_SERVICE)
            .setPriority(NotificationCompat.PRIORITY_LOW)
            .build()
    }
}
