package com.example.autodiscoveryservertest

import android.Manifest
import android.content.pm.PackageManager
import android.os.Build
import android.os.Bundle
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.activity.result.contract.ActivityResultContracts
import androidx.compose.foundation.background
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Box
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxSize
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.height
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.shape.CircleShape
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.Button
import androidx.compose.material3.ButtonDefaults
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Text
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.mutableStateOf
import androidx.compose.runtime.remember
import androidx.compose.runtime.rememberCoroutineScope
import androidx.compose.runtime.setValue
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.draw.clip
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import com.example.autodiscoveryservertest.config.DeviceRole
import com.example.autodiscoveryservertest.data.entity.InboxMessage
import com.example.autodiscoveryservertest.discovery.BrokerInfo
import com.example.autodiscoveryservertest.network.NetworkState
import com.example.autodiscoveryservertest.sync.SyncEngine
import com.example.autodiscoveryservertest.sync.SyncState
import com.example.autodiscoveryservertest.ui.theme.AutoDiscoveryServerTestTheme
import com.google.gson.Gson
import com.google.gson.JsonObject
import kotlinx.coroutines.launch
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale

class MainActivity : ComponentActivity() {

    private val notificationPermissionLauncher =
        registerForActivityResult(ActivityResultContracts.RequestPermission()) { _ -> }

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        enableEdgeToEdge()

        if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
            if (checkSelfPermission(Manifest.permission.POST_NOTIFICATIONS) != PackageManager.PERMISSION_GRANTED) {
                notificationPermissionLauncher.launch(Manifest.permission.POST_NOTIFICATIONS)
            }
        }

        val app = application as PosApplication

        setContent {
            AutoDiscoveryServerTestTheme {
                Scaffold(modifier = Modifier.fillMaxSize()) { innerPadding ->
                    var engineReady by remember { mutableStateOf(app.syncEngine != null) }

                    if (!engineReady) {
                        RoleSelectionScreen(
                            modifier = Modifier.padding(innerPadding),
                            onRoleSelected = { role ->
                                app.initializeSyncEngine(role)
                                engineReady = true
                            }
                        )
                    } else {
                        SyncDashboard(
                            syncEngine = app.syncEngine!!,
                            modifier = Modifier.padding(innerPadding),
                            onResetRole = {
                                app.syncEngine?.stop()
                                app.roleManager.clearRole()
                                recreate()
                            }
                        )
                    }
                }
            }
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// ROLE SELECTION SCREEN
// ═══════════════════════════════════════════════════════════════════════════

@Composable
fun RoleSelectionScreen(
    modifier: Modifier = Modifier,
    onRoleSelected: (DeviceRole) -> Unit
) {
    Column(
        modifier = modifier
            .fillMaxSize()
            .padding(32.dp),
        verticalArrangement = Arrangement.Center,
        horizontalAlignment = Alignment.CenterHorizontally
    ) {
        Text(
            text = "POS Device Setup",
            style = MaterialTheme.typography.headlineLarge,
            fontWeight = FontWeight.Bold,
            textAlign = TextAlign.Center
        )
        Spacer(modifier = Modifier.height(8.dp))
        Text(
            text = "How will this device be used?",
            style = MaterialTheme.typography.bodyLarge,
            color = MaterialTheme.colorScheme.onSurfaceVariant,
            textAlign = TextAlign.Center
        )
        Spacer(modifier = Modifier.height(48.dp))

        Card(
            modifier = Modifier.fillMaxWidth(),
            shape = RoundedCornerShape(16.dp),
            elevation = CardDefaults.cardElevation(defaultElevation = 4.dp)
        ) {
            Column(
                modifier = Modifier.fillMaxWidth().padding(24.dp),
                horizontalAlignment = Alignment.CenterHorizontally
            ) {
                Text("Main Terminal", style = MaterialTheme.typography.titleLarge, fontWeight = FontWeight.Bold)
                Spacer(modifier = Modifier.height(8.dp))
                Text(
                    "Runs the MQTT broker. Other devices connect to this one. Only ONE device per store should be the main terminal.",
                    style = MaterialTheme.typography.bodyMedium,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                    textAlign = TextAlign.Center
                )
                Spacer(modifier = Modifier.height(16.dp))
                Button(
                    onClick = { onRoleSelected(DeviceRole.SERVER) },
                    modifier = Modifier.fillMaxWidth()
                ) { Text("Set as SERVER", fontWeight = FontWeight.Bold) }
            }
        }

        Spacer(modifier = Modifier.height(24.dp))

        Card(
            modifier = Modifier.fillMaxWidth(),
            shape = RoundedCornerShape(16.dp),
            elevation = CardDefaults.cardElevation(defaultElevation = 4.dp)
        ) {
            Column(
                modifier = Modifier.fillMaxWidth().padding(24.dp),
                horizontalAlignment = Alignment.CenterHorizontally
            ) {
                Text("POS Terminal", style = MaterialTheme.typography.titleLarge, fontWeight = FontWeight.Bold)
                Spacer(modifier = Modifier.height(8.dp))
                Text(
                    "Discovers and connects to the Main Terminal automatically. Multiple POS terminals can exist per store.",
                    style = MaterialTheme.typography.bodyMedium,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                    textAlign = TextAlign.Center
                )
                Spacer(modifier = Modifier.height(16.dp))
                Button(
                    onClick = { onRoleSelected(DeviceRole.CLIENT) },
                    modifier = Modifier.fillMaxWidth(),
                    colors = ButtonDefaults.buttonColors(containerColor = MaterialTheme.colorScheme.secondary)
                ) { Text("Set as CLIENT", fontWeight = FontWeight.Bold) }
            }
        }
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// SYNC DASHBOARD
// ═══════════════════════════════════════════════════════════════════════════

@Composable
fun SyncDashboard(
    syncEngine: SyncEngine,
    modifier: Modifier = Modifier,
    onResetRole: () -> Unit
) {
    val syncState by syncEngine.state.collectAsState()
    val networkState by syncEngine.networkMonitor.networkState.collectAsState()
    val pendingCount by syncEngine.outboxRepository.pendingCount().collectAsState(initial = 0)
    val syncedCount by syncEngine.outboxRepository.syncedCount().collectAsState(initial = 0)
    val inboxCount by syncEngine.inboxRepository.totalCount().collectAsState(initial = 0)
    val recentMessages by syncEngine.inboxRepository.recentMessages(10).collectAsState(initial = emptyList())
    val scope = rememberCoroutineScope()

    Column(
        modifier = modifier
            .fillMaxSize()
            .verticalScroll(rememberScrollState())
            .padding(16.dp),
        verticalArrangement = Arrangement.spacedBy(12.dp)
    ) {
        // Header
        Text(
            text = "POS Sync Dashboard",
            style = MaterialTheme.typography.headlineMedium,
            fontWeight = FontWeight.Bold
        )

        // Role + Device info
        val roleLabel = if (syncEngine.deviceRole == DeviceRole.SERVER) "SERVER" else "CLIENT"
        val roleColor = if (syncEngine.deviceRole == DeviceRole.SERVER)
            MaterialTheme.colorScheme.primary else MaterialTheme.colorScheme.secondary

        Row(verticalAlignment = Alignment.CenterVertically) {
            Box(
                modifier = Modifier
                    .background(roleColor, RoundedCornerShape(4.dp))
                    .padding(horizontal = 8.dp, vertical = 2.dp)
            ) {
                Text(
                    text = roleLabel,
                    color = MaterialTheme.colorScheme.onPrimary,
                    style = MaterialTheme.typography.labelMedium,
                    fontWeight = FontWeight.Bold
                )
            }
            Spacer(modifier = Modifier.width(8.dp))
            Text(
                text = "Device: ${syncEngine.config.deviceName.ifEmpty { syncEngine.config.deviceId }}  |  Store: ${syncEngine.config.storeId}",
                style = MaterialTheme.typography.bodySmall,
                fontFamily = FontFamily.Monospace,
                color = MaterialTheme.colorScheme.onSurfaceVariant
            )
        }

        // Sync Status
        StatusCard(title = "Sync Status", state = syncState)

        // Network
        NetworkCard(networkState = networkState)

        // Connected Server Info (for CLIENT devices)
        val currentBroker = syncEngine.getCurrentBroker()
        if (syncEngine.deviceRole == DeviceRole.CLIENT && currentBroker != null) {
            BrokerInfoCard(broker = currentBroker)
        }

        // Outbox + Inbox counters side by side
        Row(
            modifier = Modifier.fillMaxWidth(),
            horizontalArrangement = Arrangement.spacedBy(12.dp)
        ) {
            CounterCard(
                title = "Outbox",
                subtitle = if (pendingCount == 0) "All synced" else "$pendingCount pending",
                count = syncedCount,
                countLabel = "synced",
                countColor = MaterialTheme.colorScheme.primary,
                modifier = Modifier.weight(1f)
            )
            CounterCard(
                title = "Inbox",
                subtitle = "From other devices",
                count = inboxCount,
                countLabel = "received",
                countColor = Color(0xFF4CAF50),
                modifier = Modifier.weight(1f)
            )
        }

        // Pending indicator
        if (pendingCount > 0) {
            Card(
                modifier = Modifier.fillMaxWidth(),
                colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.errorContainer),
                shape = RoundedCornerShape(8.dp)
            ) {
                Text(
                    text = "$pendingCount messages waiting to sync...",
                    modifier = Modifier.padding(12.dp),
                    color = MaterialTheme.colorScheme.onErrorContainer,
                    style = MaterialTheme.typography.bodyMedium,
                    fontWeight = FontWeight.Medium
                )
            }
        }

        HorizontalDivider()

        // ── Received Messages Feed ──────────────────────────────────────
        Text(
            text = "Received Messages",
            style = MaterialTheme.typography.titleMedium,
            fontWeight = FontWeight.SemiBold
        )

        if (recentMessages.isEmpty()) {
            Card(
                modifier = Modifier.fillMaxWidth(),
                shape = RoundedCornerShape(8.dp),
                colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surfaceVariant)
            ) {
                Text(
                    text = "No messages received yet.\nSend an order from another device to see it here.",
                    modifier = Modifier.padding(16.dp),
                    style = MaterialTheme.typography.bodyMedium,
                    color = MaterialTheme.colorScheme.onSurfaceVariant,
                    textAlign = TextAlign.Center
                )
            }
        } else {
            recentMessages.forEach { msg ->
                ReceivedMessageCard(message = msg)
            }
        }

        HorizontalDivider()

        // ── Test Actions ────────────────────────────────────────────────
        Text(
            text = "Send Data",
            style = MaterialTheme.typography.titleMedium,
            fontWeight = FontWeight.SemiBold
        )

        Button(
            onClick = {
                scope.launch {
                    val orderJson = """
                        {
                            "messageId": "${java.util.UUID.randomUUID()}",
                            "type": "order",
                            "orderId": "ORD-${System.currentTimeMillis()}",
                            "items": [{"name": "Espresso", "qty": 2, "price": 4.50}],
                            "total": 9.00,
                            "timestamp": ${System.currentTimeMillis()}
                        }
                    """.trimIndent()
                    syncEngine.publishOrder(orderJson)
                }
            },
            modifier = Modifier.fillMaxWidth()
        ) { Text("Send Test Order") }

        Button(
            onClick = {
                scope.launch {
                    val inventoryJson = """
                        {
                            "messageId": "${java.util.UUID.randomUUID()}",
                            "type": "inventory",
                            "sku": "SKU-001",
                            "delta": -2,
                            "reason": "sold",
                            "timestamp": ${System.currentTimeMillis()}
                        }
                    """.trimIndent()
                    syncEngine.publishInventoryUpdate(inventoryJson)
                }
            },
            modifier = Modifier.fillMaxWidth()
        ) { Text("Send Inventory Update") }

        Button(
            onClick = {
                scope.launch {
                    repeat(5) { i ->
                        val payload = """
                            {
                                "messageId": "${java.util.UUID.randomUUID()}",
                                "type": "order",
                                "orderId": "BATCH-${System.currentTimeMillis()}-$i",
                                "items": [{"name": "Item $i", "qty": 1, "price": ${i + 1}.00}],
                                "total": ${i + 1}.00,
                                "timestamp": ${System.currentTimeMillis()}
                            }
                        """.trimIndent()
                        syncEngine.publishOrder(payload)
                    }
                }
            },
            modifier = Modifier.fillMaxWidth()
        ) { Text("Send 5 Orders (Batch)") }

        HorizontalDivider()

        OutlinedButton(
            onClick = onResetRole,
            modifier = Modifier.fillMaxWidth(),
            colors = ButtonDefaults.outlinedButtonColors(contentColor = MaterialTheme.colorScheme.error)
        ) { Text("Reset Device Role") }

        Spacer(modifier = Modifier.height(32.dp))
    }
}

// ═══════════════════════════════════════════════════════════════════════════
// REUSABLE CARDS
// ═══════════════════════════════════════════════════════════════════════════

@Composable
fun StatusCard(title: String, state: SyncState) {
    val (statusColor, statusText) = when (state) {
        is SyncState.Idle -> Color.Gray to "Idle"
        is SyncState.StartingBroker -> Color(0xFFFFA000) to "Starting embedded broker..."
        is SyncState.BrokerRunning -> Color(0xFF4CAF50) to "Broker running (port ${state.port})"
        is SyncState.BrokerRunningNoWifi -> Color(0xFFFF9800) to "Broker running (Wi-Fi off)"
        is SyncState.Discovering -> Color(0xFFFFA000) to "Discovering broker..."
        is SyncState.Connecting -> Color(0xFFFFA000) to "Connecting to ${state.broker.host}"
        is SyncState.Connected -> Color(0xFF4CAF50) to "Connected (${if (state.broker.isLocal) "LAN" else "Cloud"})"
        is SyncState.Syncing -> Color(0xFF2196F3) to "Syncing (${state.pendingCount} pending)"
        is SyncState.Offline -> Color(0xFFF44336) to "Offline — queuing locally"
        is SyncState.Error -> Color(0xFFF44336) to "Error: ${state.message}"
    }

    Card(
        modifier = Modifier.fillMaxWidth(),
        elevation = CardDefaults.cardElevation(defaultElevation = 2.dp),
        shape = RoundedCornerShape(12.dp)
    ) {
        Row(
            modifier = Modifier.fillMaxWidth().padding(16.dp),
            verticalAlignment = Alignment.CenterVertically
        ) {
            Box(
                modifier = Modifier.size(12.dp).clip(CircleShape).background(statusColor)
            )
            Spacer(modifier = Modifier.width(12.dp))
            Column {
                Text(title, style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
                Text(statusText, style = MaterialTheme.typography.bodyMedium, color = MaterialTheme.colorScheme.onSurfaceVariant)
            }
        }
    }
}

@Composable
fun NetworkCard(networkState: NetworkState) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        elevation = CardDefaults.cardElevation(defaultElevation = 2.dp),
        shape = RoundedCornerShape(12.dp)
    ) {
        Column(
            modifier = Modifier.fillMaxWidth().padding(16.dp),
            verticalArrangement = Arrangement.spacedBy(4.dp)
        ) {
            Text("Network", style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
            InfoRow("Connected", if (networkState.isConnected) "Yes" else "No")
            InfoRow("Wi-Fi", if (networkState.isWifi) "Yes" else "No")
            InfoRow("Internet", if (networkState.hasInternet) "Yes" else "No")
            InfoRow("LAN Reachable", if (networkState.canReachLan) "Yes" else "No")
            InfoRow("Cloud Reachable", if (networkState.canReachCloud) "Yes" else "No")
        }
    }
}

@Composable
fun BrokerInfoCard(broker: BrokerInfo) {
    Card(
        modifier = Modifier.fillMaxWidth(),
        elevation = CardDefaults.cardElevation(defaultElevation = 2.dp),
        shape = RoundedCornerShape(12.dp),
        colors = CardDefaults.cardColors(
            containerColor = MaterialTheme.colorScheme.secondaryContainer
        )
    ) {
        Column(
            modifier = Modifier.fillMaxWidth().padding(16.dp),
            verticalArrangement = Arrangement.spacedBy(4.dp)
        ) {
            Text(
                "Connected Server",
                style = MaterialTheme.typography.titleSmall,
                fontWeight = FontWeight.SemiBold,
                color = MaterialTheme.colorScheme.onSecondaryContainer
            )
            if (broker.serverDeviceName != null) {
                InfoRow("Server device", broker.serverDeviceName!!)
            }
            InfoRow("Host", broker.host)
            InfoRow("Port", broker.port.toString())
            if (broker.serviceName.isNotEmpty()) {
                InfoRow("Service", broker.serviceName)
            }
            InfoRow("Location", if (broker.isLocal) "LAN (Local)" else "Cloud (Remote)")
            InfoRow("TLS", if (broker.useTls) "Enabled" else "Disabled")
            if (broker.useWebSocket) {
                InfoRow("Protocol", "WebSocket")
            }
        }
    }
}

@Composable
fun CounterCard(
    title: String,
    subtitle: String,
    count: Int,
    countLabel: String,
    countColor: Color,
    modifier: Modifier = Modifier
) {
    Card(
        modifier = modifier,
        elevation = CardDefaults.cardElevation(defaultElevation = 2.dp),
        shape = RoundedCornerShape(12.dp)
    ) {
        Column(
            modifier = Modifier.fillMaxWidth().padding(16.dp),
            horizontalAlignment = Alignment.CenterHorizontally
        ) {
            Text(title, style = MaterialTheme.typography.titleSmall, fontWeight = FontWeight.SemiBold)
            Spacer(modifier = Modifier.height(4.dp))
            Text(
                text = "$count",
                fontSize = 32.sp,
                fontWeight = FontWeight.Bold,
                color = countColor
            )
            Text(
                text = countLabel,
                style = MaterialTheme.typography.labelSmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant
            )
            Spacer(modifier = Modifier.height(4.dp))
            Text(
                text = subtitle,
                style = MaterialTheme.typography.bodySmall,
                color = MaterialTheme.colorScheme.onSurfaceVariant,
                textAlign = TextAlign.Center
            )
        }
    }
}

@Composable
fun ReceivedMessageCard(message: InboxMessage) {
    val timeFormat = remember { SimpleDateFormat("HH:mm:ss", Locale.getDefault()) }
    val timeStr = remember(message.receivedAt) { timeFormat.format(Date(message.receivedAt)) }

    // Parse topic to get category and sender
    val parts = message.topic.split("/")
    val category = if (parts.size >= 3) parts[2].uppercase() else "MSG"
    val senderId = if (parts.size >= 4) parts[3] else "unknown"

    // Try to extract readable info from JSON payload
    val summary = remember(message.payload) {
        try {
            val json = Gson().fromJson(message.payload, JsonObject::class.java)
            when {
                json.has("orderId") -> "Order: ${json.get("orderId").asString}"
                json.has("sku") -> "SKU: ${json.get("sku").asString} (${json.get("delta")?.asString ?: ""})"
                else -> message.payload.take(60)
            }
        } catch (_: Exception) {
            message.payload.take(60)
        }
    }

    val categoryColor = when (category) {
        "ORDERS" -> Color(0xFF2196F3)
        "INVENTORY" -> Color(0xFFFF9800)
        else -> Color.Gray
    }

    Card(
        modifier = Modifier.fillMaxWidth(),
        elevation = CardDefaults.cardElevation(defaultElevation = 1.dp),
        shape = RoundedCornerShape(8.dp)
    ) {
        Row(
            modifier = Modifier.fillMaxWidth().padding(12.dp),
            verticalAlignment = Alignment.CenterVertically
        ) {
            // Category badge
            Box(
                modifier = Modifier
                    .background(categoryColor, RoundedCornerShape(4.dp))
                    .padding(horizontal = 6.dp, vertical = 2.dp)
            ) {
                Text(
                    text = category,
                    color = Color.White,
                    style = MaterialTheme.typography.labelSmall,
                    fontWeight = FontWeight.Bold
                )
            }

            Spacer(modifier = Modifier.width(10.dp))

            Column(modifier = Modifier.weight(1f)) {
                Text(
                    text = summary,
                    style = MaterialTheme.typography.bodyMedium,
                    fontWeight = FontWeight.Medium,
                    maxLines = 1,
                    overflow = TextOverflow.Ellipsis
                )
                Text(
                    text = "From: $senderId",
                    style = MaterialTheme.typography.bodySmall,
                    color = MaterialTheme.colorScheme.onSurfaceVariant
                )
            }

            Text(
                text = timeStr,
                style = MaterialTheme.typography.labelSmall,
                fontFamily = FontFamily.Monospace,
                color = MaterialTheme.colorScheme.onSurfaceVariant
            )
        }
    }
}

@Composable
fun InfoRow(label: String, value: String) {
    Row(
        modifier = Modifier.fillMaxWidth(),
        horizontalArrangement = Arrangement.SpaceBetween
    ) {
        Text(label, style = MaterialTheme.typography.bodySmall, color = MaterialTheme.colorScheme.onSurfaceVariant)
        Text(value, style = MaterialTheme.typography.bodySmall, fontWeight = FontWeight.Medium, fontFamily = FontFamily.Monospace)
    }
}
