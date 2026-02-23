# AutoDiscoveryServerTest

Android POS demo app for LAN auto-discovery and local sync between devices.

This project uses:
- mDNS (`NsdManager`) to discover the server device automatically
- embedded HTTP server (Ktor) on the SERVER device
- Retrofit/OkHttp HTTP client on CLIENT devices
- Room for local persistence
- Compose UI for setup + dashboard

## What This App Does

Two Android devices can sync over the same Wi-Fi/LAN without manually entering server IP (manual IP is still available as fallback in UI).

- One device acts as `SERVER` and runs an embedded HTTP API on port `8080`.
- Other devices act as `CLIENT` and discover the server via mDNS service type derived from the sync code.
- CLIENT sends values using `POST /sync/simple`.
- SERVER stores data in Room and shows latest count/value.

No cloud fallback is active in the current implementation; sync is LAN-focused.

## Tech Stack

### Platform and language
- Kotlin `2.0.21`
- Android Gradle Plugin `8.11.2`
- Compile/Target SDK `36`
- Min SDK `29`
- Java/Kotlin JVM target `11`

### UI
- Jetpack Compose (BOM `2024.09.00`)
- Material 3
- Activity Compose + Lifecycle Runtime

### Data and persistence
- Room `2.6.1` (with KSP)
- SQLite via Room (`PosDatabase`, `RelayMessage`, `RelayDao`)

### Networking
- Embedded server: Ktor Server `2.3.12` (CIO engine + Gson serialization)
- Client HTTP: Retrofit `2.11.0` + OkHttp `4.12.0`
- JSON: Gson `2.11.0`

### Async/reactive
- Kotlin Coroutines `1.8.1`
- StateFlow for sync/network/ui state propagation

### Android system services used
- `NsdManager` for mDNS registration/discovery
- `ConnectivityManager.NetworkCallback` for network monitoring
- Foreground service + notification for persistent SERVER process
- Android Keystore for generated device identity keypair

## High-Level Architecture

```text
MainActivity (Compose UI)
  -> PosApplication (role + sync code bootstrap)
    -> SyncEngine (state machine / orchestration)
      -> MdnsDiscoveryManager (LAN discovery/advertise)
      -> NetworkMonitor (Wi-Fi/internet state)
      -> EmbeddedHttpServer (SERVER only)
      -> SyncApiClient (CLIENT HTTP calls)
      -> Room (RelayMessage storage)
```

## Runtime Flow (End-to-End)

### 1) First app launch / setup

1. App starts `PosApplication`.
2. If role + sync code already saved, `SyncEngine` auto-starts.
3. Otherwise UI shows:
   - Sync code screen
   - Role selection screen (`SERVER` or `CLIENT`)
4. After selection, app creates `SyncEngine` with role + sync code and starts it.

### 2) SERVER flow

1. `SyncEngine` enters `StartingBroker`.
2. Starts Ktor server on `8080` (`EmbeddedHttpServer`).
3. Registers mDNS service through `MdnsDiscoveryManager` using service type:
   - `_possync_{sha256(syncCode-prefix)}._tcp.`
4. Starts `SyncForegroundService` (SERVER only), keeps process alive.
5. Monitors network:
   - Wi-Fi changes trigger mDNS unregister/re-register
   - Wi-Fi loss shows broker-running-without-wifi state

### 3) CLIENT flow

1. `SyncEngine` starts network monitoring.
2. If LAN reachable (`isConnected && isWifi`), client starts mDNS discovery.
3. On discovered service resolve, gets server host/port and connects via Retrofit.
4. UI shows connected server card and allows sending values.
5. If disconnected or stale connection detected, engine rediscovery path is triggered.

### 4) Send value flow

1. User enters value and taps `Send to Server`.
2. CLIENT calls `POST /sync/simple` with:
   - `deviceId`
   - `value`
3. SERVER stores as `RelayMessage` in Room.
4. CLIENT updates status with success/failure response.

### 5) Recovery flow

- If send fails:
  - client status is updated
  - rediscovery/manual-IP flow can be used
- If network drops:
  - engine moves to `Offline`
  - when LAN returns, discovery/connect resumes
- If app is reset:
  - role + sync code cleared
  - device identity cleared
  - local DB wiped

## API Contract

Implemented in `SyncApi` and served by `EmbeddedHttpServer`.

- `POST /sync/simple`
  - Request: `SimpleValueRequest(deviceId, value)`
  - Response: `SimpleValueResponse(success, message, storedValue)`
- `POST /sync/outbox`
  - Request: `OutboxPushRequest(deviceId, messages[])`
  - Response: HTTP 200
- `GET /sync/inbox?deviceId=...`
  - Response: `InboxPullResponse(messages[])`

## Key Project Files

- `app/src/main/java/com/example/autodiscoveryservertest/PosApplication.kt`
  - App bootstrap, role persistence wiring, sync engine initialization.
- `app/src/main/java/com/example/autodiscoveryservertest/MainActivity.kt`
  - Setup screens + dashboard + recovery UI.
- `app/src/main/java/com/example/autodiscoveryservertest/sync/SyncEngine.kt`
  - Main orchestration and state transitions.
- `app/src/main/java/com/example/autodiscoveryservertest/discovery/MdnsDiscoveryManager.kt`
  - mDNS discovery/registration.
- `app/src/main/java/com/example/autodiscoveryservertest/server/EmbeddedHttpServer.kt`
  - Embedded Ktor API server.
- `app/src/main/java/com/example/autodiscoveryservertest/api/SyncApiClient.kt`
  - Retrofit client creation.
- `app/src/main/java/com/example/autodiscoveryservertest/network/NetworkMonitor.kt`
  - Connectivity callbacks and `NetworkState`.
- `app/src/main/java/com/example/autodiscoveryservertest/data/db/PosDatabase.kt`
  - Room DB singleton and reset.
- `app/src/main/java/com/example/autodiscoveryservertest/sync/SyncForegroundService.kt`
  - Persistent notification for SERVER runtime.

## Permissions Used

From `AndroidManifest.xml`:
- `INTERNET`
- `ACCESS_NETWORK_STATE`
- `ACCESS_WIFI_STATE`
- `CHANGE_WIFI_MULTICAST_STATE` (mDNS support)
- `FOREGROUND_SERVICE`
- `FOREGROUND_SERVICE_DATA_SYNC`
- `POST_NOTIFICATIONS` (Android 13+)

## Build and Run

1. Open project in Android Studio.
2. Build `app` module and install on two devices on same Wi-Fi.
3. On device A:
   - enter same sync code as device B
   - choose `SERVER`
4. On device B:
   - enter same sync code
   - choose `CLIENT`
5. Wait for discovery and send test values from CLIENT.

## Current Constraints / Notes

- Cloud fallback is intentionally removed from active flow.
- Transport is currently HTTP on LAN (`usesCleartextTraffic=true`).
- Sync code controls discovery scope (hashed service type), not full API auth.
- `SyncConfig.cloudServerUrl` still exists in config model for compatibility, but is not used by reconnect flow.

## Suggested Next Hardening Steps

- Add API-level authentication (token/HMAC based on pairing).
- Add explicit health-check handshake before marking `Connected`.
- Add message cursor/ack model for inbox polling.
- Add retention cleanup job for old relay messages.
- Move from cleartext HTTP to HTTPS/TLS for production.
