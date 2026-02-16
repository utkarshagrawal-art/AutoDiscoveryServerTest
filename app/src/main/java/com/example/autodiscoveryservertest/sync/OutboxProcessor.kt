package com.example.autodiscoveryservertest.sync

import android.util.Log
import com.example.autodiscoveryservertest.data.entity.OutboxMessage
import com.example.autodiscoveryservertest.data.repository.OutboxRepository
import com.example.autodiscoveryservertest.mqtt.PosMqttClient
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch

/**
 * Drains the persistent outbox by publishing pending messages over MQTT.
 *
 * Design:
 *   - Runs a continuous loop that polls the outbox for PENDING / FAILED messages.
 *   - For each message: mark SENDING → publish → mark SYNCED (or FAILED).
 *   - Uses exponential backoff on repeated failures (capped at 60 s).
 *   - A [Channel] acts as a "nudge" signal: when a new message is enqueued,
 *     the caller calls [notifyNewMessage] to wake the loop immediately.
 *   - The loop also polls every [pollIntervalMs] in case nudges are missed.
 *
 * Idempotency:
 *   The messageId (UUID) is embedded in the MQTT payload. The receiver uses
 *   INSERT … ON CONFLICT IGNORE to deduplicate retransmissions.
 *
 * Crash safety:
 *   On startup, [OutboxRepository.resetStaleInFlight] moves any SENDING
 *   messages back to PENDING so they are retried.
 */
class OutboxProcessor(
    private val repository: OutboxRepository,
    private val mqttClient: PosMqttClient,
    private val scope: CoroutineScope
) {

    companion object {
        private const val TAG = "OutboxProcessor"
        private const val BATCH_SIZE = 20
        private const val BASE_BACKOFF_MS = 1_000L
        private const val MAX_BACKOFF_MS = 60_000L
        private const val POLL_INTERVAL_MS = 5_000L
    }

    private var processingJob: Job? = null
    private val nudgeChannel = Channel<Unit>(Channel.CONFLATED)
    private var consecutiveFailures = 0

    fun startProcessing() {
        if (processingJob?.isActive == true) return

        processingJob = scope.launch {
            Log.i(TAG, "Outbox processor started")

            // Reset any messages stuck in SENDING from a previous crash
            repository.resetStaleInFlight()

            while (isActive) {
                try {
                    val published = processOneBatch()
                    if (published > 0) {
                        consecutiveFailures = 0
                        // Immediately check for more
                        continue
                    }
                } catch (e: Exception) {
                    Log.e(TAG, "Batch processing error", e)
                    consecutiveFailures++
                }

                // Wait for a nudge or poll interval (whichever comes first)
                val backoff = calculateBackoff()
                val waitMs = if (consecutiveFailures > 0) backoff else POLL_INTERVAL_MS
                waitForNudgeOrTimeout(waitMs)
            }

            Log.i(TAG, "Outbox processor stopped")
        }
    }

    fun stopProcessing() {
        processingJob?.cancel()
        processingJob = null
    }

    /** Wake the processor loop immediately (call after enqueuing a new message). */
    fun notifyNewMessage() {
        nudgeChannel.trySend(Unit)
    }

    // ── Internal ────────────────────────────────────────────────────────

    /**
     * Fetches a batch of pending messages, publishes them, and updates status.
     * Returns the number of successfully published messages.
     */
    private suspend fun processOneBatch(): Int {
        if (!mqttClient.isConnected()) {
            return 0
        }

        val messages = repository.getPendingMessages(BATCH_SIZE)
        if (messages.isEmpty()) return 0

        Log.d(TAG, "Processing batch of ${messages.size} messages")
        var successCount = 0

        for (msg in messages) {
            if (!mqttClient.isConnected()) {
                Log.w(TAG, "Connection lost mid-batch; aborting")
                break
            }
            val success = publishSingle(msg)
            if (success) successCount++
        }

        return successCount
    }

    private suspend fun publishSingle(msg: OutboxMessage): Boolean {
        return try {
            repository.markSending(msg.messageId)

            mqttClient.publish(
                topic = msg.topic,
                payload = msg.payload.toByteArray(Charsets.UTF_8),
                qos = msg.qos,
                retain = msg.retainFlag
            )

            // Paho's publish with QoS 1/2 only completes the future after
            // the broker acknowledges (PUBACK / PUBCOMP), so at this point
            // we can safely mark it as SYNCED.
            repository.markSynced(msg.messageId)
            Log.d(TAG, "Message ${msg.messageId} synced")
            true
        } catch (e: Exception) {
            Log.e(TAG, "Failed to publish ${msg.messageId} (attempt ${msg.attemptCount + 1})", e)
            repository.markFailed(msg.messageId)
            false
        }
    }

    private fun calculateBackoff(): Long {
        if (consecutiveFailures <= 0) return BASE_BACKOFF_MS
        val backoff = BASE_BACKOFF_MS * (1L shl (consecutiveFailures - 1).coerceAtMost(6))
        return backoff.coerceAtMost(MAX_BACKOFF_MS)
    }

    private suspend fun waitForNudgeOrTimeout(timeoutMs: Long) {
        // Use select-like behavior: either a nudge arrives or we time out
        val nudgeJob = scope.launch {
            nudgeChannel.receive()
        }
        val timerJob = scope.launch {
            delay(timeoutMs)
        }

        // Wait for whichever finishes first
        try {
            kotlinx.coroutines.selects.select {
                nudgeJob.onJoin { }
                timerJob.onJoin { }
            }
        } finally {
            nudgeJob.cancel()
            timerJob.cancel()
        }
    }
}
