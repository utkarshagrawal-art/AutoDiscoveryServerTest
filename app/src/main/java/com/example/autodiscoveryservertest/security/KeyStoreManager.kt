package com.example.autodiscoveryservertest.security

import android.content.Context
import android.security.keystore.KeyGenParameterSpec
import android.security.keystore.KeyProperties
import android.util.Log
import java.security.KeyPairGenerator
import java.security.KeyStore
import java.security.cert.X509Certificate
import java.util.UUID

/**
 * Manages device identity keys in the Android Keystore.
 *
 * On first launch, a unique device key-pair is generated and stored in the
 * hardware-backed Android Keystore. This key never leaves the device and is
 * used for:
 *   - mTLS client authentication against the MQTT broker
 *   - Generating a stable device fingerprint for ACL enforcement
 *
 * The key survives app updates but is wiped on factory reset, which is the
 * correct POS security behavior.
 */
class KeyStoreManager(private val context: Context) {

    companion object {
        private const val TAG = "KeyStoreManager"
        private const val ANDROID_KEYSTORE = "AndroidKeyStore"
        private const val DEVICE_KEY_ALIAS = "pos_device_identity"
        private const val PREFS_NAME = "pos_device_prefs"
        private const val PREF_DEVICE_ID = "device_id"
    }

    private val keyStore: KeyStore = KeyStore.getInstance(ANDROID_KEYSTORE).apply { load(null) }

    /**
     * Returns a stable, unique device ID persisted across app restarts.
     * This is NOT the hardware serial — it is a UUID generated on first launch
     * and stored in SharedPreferences (backed up if allowBackup is true).
     */
    fun getDeviceId(): String {
        val prefs = context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
        return prefs.getString(PREF_DEVICE_ID, null) ?: run {
            val id = UUID.randomUUID().toString().replace("-", "").take(12)
            prefs.edit().putString(PREF_DEVICE_ID, id).apply()
            id
        }
    }

    /** Ensures the device identity key-pair exists; generates it if missing. */
    fun ensureDeviceKeyPair() {
        if (keyStore.containsAlias(DEVICE_KEY_ALIAS)) {
            Log.d(TAG, "Device key-pair already exists")
            return
        }
        Log.i(TAG, "Generating device identity key-pair in Android Keystore")
        val spec = KeyGenParameterSpec.Builder(
            DEVICE_KEY_ALIAS,
            KeyProperties.PURPOSE_SIGN or KeyProperties.PURPOSE_VERIFY
        )
            .setKeySize(2048)
            .setDigests(KeyProperties.DIGEST_SHA256, KeyProperties.DIGEST_SHA512)
            .setSignaturePaddings(KeyProperties.SIGNATURE_PADDING_RSA_PKCS1)
            .setUserAuthenticationRequired(false)
            .build()

        KeyPairGenerator.getInstance(KeyProperties.KEY_ALGORITHM_RSA, ANDROID_KEYSTORE)
            .apply { initialize(spec) }
            .generateKeyPair()
        Log.i(TAG, "Device key-pair generated successfully")
    }

    /** Retrieves the self-signed certificate from the Keystore entry. */
    fun getDeviceCertificate(): X509Certificate? {
        return try {
            keyStore.getCertificate(DEVICE_KEY_ALIAS) as? X509Certificate
        } catch (e: Exception) {
            Log.e(TAG, "Failed to retrieve device certificate", e)
            null
        }
    }

    /** Returns the private key entry (for SSL context building). */
    fun getPrivateKeyEntry(): KeyStore.PrivateKeyEntry? {
        return try {
            keyStore.getEntry(DEVICE_KEY_ALIAS, null) as? KeyStore.PrivateKeyEntry
        } catch (e: Exception) {
            Log.e(TAG, "Failed to retrieve private key entry", e)
            null
        }
    }

    /**
     * Computes a short fingerprint of the device certificate for logging
     * and ACL identification (NOT for security — use full cert chain for auth).
     */
    fun getDeviceFingerprint(): String {
        val cert = getDeviceCertificate() ?: return "unknown"
        val digest = java.security.MessageDigest.getInstance("SHA-256")
        val hash = digest.digest(cert.encoded)
        return hash.take(8).joinToString("") { "%02x".format(it) }
    }

    /**
     * Clears local device identity so next launch behaves like fresh install:
     * - removes generated deviceId from SharedPreferences
     * - deletes keystore alias if present
     */
    fun clearDeviceIdentity() {
        try {
            context.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE)
                .edit()
                .remove(PREF_DEVICE_ID)
                .apply()

            if (keyStore.containsAlias(DEVICE_KEY_ALIAS)) {
                keyStore.deleteEntry(DEVICE_KEY_ALIAS)
            }
            Log.i(TAG, "Device identity cleared")
        } catch (e: Exception) {
            Log.w(TAG, "Failed to clear device identity", e)
        }
    }
}
