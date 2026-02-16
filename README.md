# POS Auto-Discovery Sync System

A **POS-grade, automatic, secure, offline-first real-time data sync system** between multiple Android devices. Works both online and offline with zero user interaction.

---

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                        Android Device                               │
│                                                                     │
│  ┌──────────┐    ┌──────────────┐    ┌─────────────────────────┐   │
│  │  UI      │───>│  SyncEngine  │───>│  Outbox (Room DB)       │   │
│  │  Layer   │<───│  (Orchestrator)│<──│  PENDING → SENDING →   │   │
│  └──────────┘    └──────┬───────┘    │  SYNCED / FAILED        │   │
│                         │            └─────────────────────────┘   │
│           ┌─────────────┼─────────────┐                            │
│           │             │             │                            │
│  ┌────────▼──┐ ┌────────▼──┐ ┌───────▼────┐                      │
│  │  Network  │ │   mDNS    │ │   MQTT     │                      │
│  │  Monitor  │ │  Discovery│ │   Client   │                      │
│  │(ConnMgr)  │ │(NsdManager)│ │  (Paho)   │                      │
│  └───────────┘ └───────────┘ └─────┬──────┘                      │
│                                     │ TLS 1.2+                    │
└─────────────────────────────────────┼─────────────────────────────┘
                                      │
                    ┌─────────────────┼──────────────────┐
                    │           LAN (Wi-Fi)              │
                    │                │                    │
                    │    ┌───────────▼──────────┐        │
                    │    │  Mosquitto Broker    │        │
                    │    │  (TLS + ACLs)        │        │
                    │    │  + Avahi (mDNS)      │        │
                    │    └─────────────────────┘        │
                    └───────────────────────────────────┘
                                      │
                              (Fallback if LAN fails)
                                      │
                    ┌─────────────────▼──────────────────┐
                    │          Cloud MQTT Broker          │
                    │    (WSS, same topics & encryption)  │
                    └───────────────────────────────────┘
```

---

## Runtime Flow

```
App Launch
    ↓
Wi-Fi Connected (detected by NetworkMonitor)
    ↓
mDNS discovers broker (_mqtt._tcp)
    ↓
MQTT secure connect (TLS 1.2+)
    ↓
Subscribe to store topics
    ↓
Drain outbox (publish queued data)
    ↓
Wi-Fi drops → SyncState.Offline → queue locally
    ↓
Wi-Fi returns → auto rediscover → reconnect
    ↓
Resume sync (zero user interaction)
```

If LAN discovery fails and internet is available, the system automatically falls back to the cloud MQTT broker over WebSocket + TLS.

---

## Project Structure

```
app/src/main/java/com/example/autodiscoveryservertest/
├── data/
│   ├── entity/
│   │   ├── SyncStatus.kt          # PENDING → SENDING → SYNCED / FAILED
│   │   ├── OutboxMessage.kt       # Persistent outbox entry
│   │   └── InboxMessage.kt        # Persistent inbox entry (dedup)
│   ├── dao/
│   │   ├── OutboxDao.kt           # Room DAO for outbox operations
│   │   └── InboxDao.kt            # Room DAO for inbox operations
│   ├── db/
│   │   ├── PosDatabase.kt         # Room database singleton
│   │   └── Converters.kt          # SyncStatus ↔ String converter
│   └── repository/
│       ├── OutboxRepository.kt    # Write-first outbox pattern
│       └── InboxRepository.kt     # Dedup + process inbox
├── discovery/
│   ├── BrokerInfo.kt              # Discovered broker endpoint
│   └── MdnsDiscoveryManager.kt    # NsdManager mDNS/DNS-SD discovery
├── mqtt/
│   ├── MqttConfig.kt              # Connection configuration
│   ├── TopicManager.kt            # POS topic hierarchy
│   └── PosMqttClient.kt           # Paho async client wrapper
├── network/
│   └── NetworkMonitor.kt          # ConnectivityManager callbacks
├── security/
│   ├── KeyStoreManager.kt         # Android Keystore device identity
│   └── TlsHelper.kt              # TLS/mTLS socket factory builder
├── sync/
│   ├── SyncState.kt               # Sealed state machine
│   ├── OutboxProcessor.kt         # Batch publish + retry + backoff
│   ├── SyncEngine.kt              # Central orchestrator
│   └── SyncForegroundService.kt   # Persistent foreground service
├── PosApplication.kt              # App entry point + DI
└── MainActivity.kt                # Dashboard UI

server/
├── docker-compose.yml             # Mosquitto + Avahi stack
├── generate_certs.sh              # CA + server + client cert generator
├── mosquitto/
│   ├── mosquitto.conf             # Broker configuration
│   ├── acl.conf                   # Topic-level access control
│   └── passwd                     # Password file (placeholder)
└── avahi/
    └── pos-mqtt.service           # mDNS service advertisement
```

---

## Layer-by-Layer Explanation

### 1. Discovery Layer (`discovery/`)

**Problem:** Devices need to find the MQTT broker without manual IP entry.

**Solution:** mDNS (DNS-SD) via Android's `NsdManager`.

- The broker machine runs Avahi, advertising `_mqtt._tcp` on the LAN.
- Android devices call `NsdManager.discoverServices("_mqtt._tcp.")`.
- When the service is found, `NsdManager.resolveService()` returns the IP and port.
- No IP scanning, no manual pairing, no user interaction.

### 2. Transport Layer (`mqtt/`)

**Problem:** Reliable, ordered, acknowledged message delivery.

**Solution:** MQTT 3.1.1 via Eclipse Paho.

- **QoS 2** for financial data (orders, inventory) — exactly-once delivery.
- **QoS 1** for ACKs and config — at-least-once (idempotent by design).
- **QoS 0** for heartbeats — best effort.
- **Persistent sessions** (`cleanSession=false`): broker queues messages while device is offline.
- **File-based persistence**: Paho's `MqttDefaultFilePersistence` survives app crashes.
- **LWT (Last Will and Testament)**: broker publishes "offline" if device disconnects.

### 3. Security Layer (`security/`)

**Problem:** Encrypt all traffic; reject unauthorized devices.

**Solution:** TLS 1.2+ with optional mTLS.

- **TLS transport:** All MQTT connections use `ssl://` or `wss://`.
- **CA pinning:** The app embeds the CA certificate in `assets/certs/ca.crt`.
- **mTLS:** Each device has a key pair in Android Keystore. The broker can require client certificates.
- **Username/password:** Additional auth layer (device ID as credentials).
- **Topic ACLs:** Broker-side rules prevent devices from reading/writing unauthorized topics.
- **Android Keystore:** Private keys never leave the hardware security module.

### 4. Offline-First Data Model (`data/`)

**Problem:** Zero data loss even during crashes, restarts, or network outages.

**Solution:** Persistent outbox pattern with Room.

```
Caller → enqueueMessage()
    → Room INSERT (status = PENDING)     ← Data is SAFE here
    → OutboxProcessor picks it up
    → Paho publish() with QoS 1/2
    → Broker ACK (PUBACK/PUBCOMP)
    → Room UPDATE (status = SYNCED)
```

Key guarantees:
- Data is written to SQLite **before** any network call.
- On crash recovery, SENDING messages are reset to PENDING.
- Idempotent message IDs (UUID) prevent duplicate processing.
- Failed messages are retried with exponential backoff (1s → 2s → 4s → ... → 60s cap).
- Old synced messages are purged every 6 hours (7-day retention).

### 5. Network Monitor (`network/`)

**Problem:** React instantly to Wi-Fi drops and reconnects.

**Solution:** `ConnectivityManager.NetworkCallback`.

- Emits `NetworkState` via `StateFlow` (reactive, no polling).
- Distinguishes Wi-Fi (LAN reachable) vs. cellular (cloud only) vs. offline.
- SyncEngine reacts to state changes:
  - Wi-Fi available → start mDNS discovery
  - Wi-Fi lost → go offline, queue locally
  - Internet only → cloud fallback
  - No network → pure offline mode

### 6. Sync Engine (`sync/`)

**Problem:** Orchestrate all layers into a seamless, automatic system.

**Solution:** `SyncEngine` — a state machine that manages the entire lifecycle.

State transitions:
```
Idle → Discovering → Connecting → Connected → Syncing
                                      ↓ (Wi-Fi drop)
                                   Offline
                                      ↓ (Wi-Fi back)
                                   Discovering → ...
```

The engine:
- Starts network monitoring on `start()`.
- Discovers the broker via mDNS when Wi-Fi is available.
- Falls back to cloud broker after a 10-second LAN timeout.
- Connects with TLS, subscribes to topics, and starts the outbox processor.
- Handles disconnects by stopping the processor and scheduling reconnection.
- Publishes heartbeats every 30 seconds for device presence tracking.
- Periodically purges old synced/processed messages.

### 7. Foreground Service (`sync/SyncForegroundService`)

**Problem:** Android kills background processes aggressively.

**Solution:** A foreground service with a persistent notification.

- Keeps the SyncEngine alive indefinitely (critical for POS).
- Shows real-time sync status in the notification.
- Uses `START_STICKY` so the OS recreates it if killed for memory.

---

## MQTT Topic Design

```
pos/{storeId}/orders/{deviceId}        → Order data (QoS 2)
pos/{storeId}/inventory/{deviceId}     → Inventory changes (QoS 2)
pos/{storeId}/ack/{deviceId}           → App-level ACK (QoS 1)
pos/{storeId}/config                   → Broadcast config (QoS 1)
pos/{storeId}/heartbeat/{deviceId}     → Presence (QoS 0, retained)
```

**ACL enforcement:**
- Devices publish to `pos/{storeId}/+/{ownDeviceId}` only.
- Devices subscribe to `pos/{storeId}/+/+` (all devices in store).
- Admin/server can publish to any topic (ACKs, config).
- Unknown users get zero access (default deny).

---

## Server Setup

### Prerequisites
- Docker and Docker Compose
- OpenSSL (for certificate generation)

### Quick Start

```bash
cd server

# 1. Generate TLS certificates
chmod +x generate_certs.sh
./generate_certs.sh

# 2. Copy CA cert to Android app
cp certs/ca.crt ../app/src/main/assets/certs/ca.crt

# 3. Start the broker stack
docker compose up -d

# 4. Create user accounts
docker exec -it pos-mosquitto mosquitto_passwd -c /mosquitto/config/passwd pos-admin
docker exec -it pos-mosquitto mosquitto_passwd -b /mosquitto/config/passwd abc123 abc123password

# 5. Restart to pick up password changes
docker compose restart mosquitto

# 6. Verify
docker compose logs -f mosquitto
```

### mDNS Advertisement

The Avahi container advertises the broker as `pos-broker-store1._mqtt._tcp` on the LAN. Android devices running `NsdManager.discoverServices("_mqtt._tcp.")` will discover it automatically.

If not using Docker, install Avahi on the broker host and copy `server/avahi/pos-mqtt.service` to `/etc/avahi/services/`.

---

## Edge Case Handling

| Scenario | Behavior |
|---|---|
| **Wi-Fi drops mid-publish** | Message stays in outbox as SENDING; reset to PENDING on next startup; retried automatically |
| **App crashes** | Room DB is crash-safe (WAL journal); SENDING messages reset to PENDING on restart |
| **Device restarts** | Foreground service recreated (START_STICKY); SyncEngine.start() rediscovers and reconnects |
| **Broker goes down** | Connection lost callback triggers; SyncEngine retries with 3s delay; outbox keeps queuing |
| **Duplicate messages** | UUID-based messageId + INSERT ON CONFLICT IGNORE = safe deduplication |
| **Out-of-order messages** | Each message has a timestamp; receiver can sort by createdAt |
| **LAN broker unreachable** | 10s timeout then automatic cloud fallback via WSS |
| **No network at all** | SyncState.Offline; all data queued in Room; auto-resume on connectivity |
| **Multiple stores** | Each store has its own topic prefix `pos/{storeId}/...` |
| **Unauthorized device** | Broker rejects with CONNACK error; TLS handshake fails; ACL denies publish |

---

## Configuration

### Android App (`PosApplication.kt`)

```kotlin
val config = MqttConfig(
    clientId = "pos-$deviceId",
    storeId = "store1",                         // Your store ID
    deviceId = deviceId,                         // Auto-generated
    cloudBrokerUrl = "broker.example.com",       // Cloud fallback
    cloudBrokerPort = 8883,
    useTls = true,
    useMtls = false,                             // Enable after cert enrollment
    cleanSession = false                         // MUST be false for persistence
)
```

### Broker (`mosquitto.conf`)

Key settings:
- `listener 8883` — TLS on port 8883
- `listener 8084 protocol websockets` — WSS for cloud fallback
- `require_certificate false` — Set to `true` for mTLS
- `max_queued_messages 10000` — Queue up to 10K messages per offline client
- `persistent_client_expiration 0` — Never expire persistent sessions

---

## Testing

1. **Single device:** Run the app, tap "Send Test Order" — message appears in outbox, syncs when broker is reachable.
2. **Offline mode:** Turn off Wi-Fi, send orders — outbox count grows. Turn on Wi-Fi — messages sync automatically.
3. **Multi-device:** Run on two devices with same storeId. Orders from device A appear on device B's inbox.
4. **Crash recovery:** Send orders, force-kill app, reopen — pending messages are retried.
5. **Broker restart:** Stop Mosquitto, send orders, start Mosquitto — messages sync after reconnection.

---

## Production Checklist

- [ ] Replace self-signed certs with CA-signed certificates
- [ ] Enable mTLS (`require_certificate true`, `useMtls = true`)
- [ ] Remove plain TCP listener (port 1883) from `mosquitto.conf`
- [ ] Set up per-device certificate enrollment flow
- [ ] Configure cloud MQTT broker URL for WAN fallback
- [ ] Set up monitoring/alerting on broker health
- [ ] Add ProGuard rules to keep MQTT and Room classes
- [ ] Test with actual POS transaction volumes
- [ ] Set up certificate rotation policy
- [ ] Implement server-side order processing and ACK publishing
