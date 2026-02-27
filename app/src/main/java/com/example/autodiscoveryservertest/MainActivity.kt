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
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Card
import androidx.compose.material3.CardDefaults
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.HorizontalDivider
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.OutlinedButton
import androidx.compose.material3.Scaffold
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.DisposableEffect
import androidx.compose.runtime.LaunchedEffect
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
import androidx.compose.ui.platform.LocalLifecycleOwner
import androidx.compose.ui.text.font.FontFamily
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextAlign
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import androidx.compose.ui.unit.sp
import androidx.lifecycle.Lifecycle
import androidx.lifecycle.LifecycleEventObserver
import com.example.autodiscoveryservertest.config.DeviceRole
import com.example.autodiscoveryservertest.discovery.BrokerInfo
import com.example.autodiscoveryservertest.network.NetworkState
import com.example.autodiscoveryservertest.sync.SyncEngine
import com.example.autodiscoveryservertest.sync.SyncState
import com.example.autodiscoveryservertest.ui.theme.AutoDiscoveryServerTestTheme
import com.google.gson.Gson
import com.google.gson.JsonObject
import kotlinx.coroutines.delay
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
                    val hasSavedSyncCode = !app.roleManager.getSyncCode().isNullOrBlank()
                    val skipSyncCode = app.roleManager.isSyncCodeSkipped()
                    var showRoleScreen by remember { mutableStateOf(hasSavedSyncCode || skipSyncCode) }
                    var engineReady by remember { mutableStateOf(app.syncEngine != null) }

                    when {
                        !showRoleScreen -> SyncCodeScreen(
                            modifier = Modifier.padding(innerPadding),
                            onSyncCodeSubmitted = { syncCode ->
                                app.roleManager.setSyncCode(syncCode)
                                app.roleManager.setSyncCodeSkipped(false)
                                showRoleScreen = true
                            },
                            onSkipSyncCode = {
                                app.roleManager.setSyncCode("")
                                app.roleManager.setSyncCodeSkipped(true)
                                showRoleScreen = true
                            }
                        )
                        !engineReady -> RoleSelectionScreen(
                            modifier = Modifier.padding(innerPadding),
                            onRoleSelected = { role ->
                                val syncCode = app.roleManager.getSyncCode().orEmpty()
                                val isSkipMode = app.roleManager.isSyncCodeSkipped()
                                if (isSkipMode || syncCode.isNotBlank()) {
                                    app.initializeSyncEngine(role, syncCode, isSkipMode)
                                    engineReady = true
                                }
                            }
                        )
                        else -> SyncDashboard(
                            syncEngine = app.syncEngine!!,
                            modifier = Modifier.padding(innerPadding),
                            onResetRole = {
                                app.resetToFreshInstall()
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
// SYNC CODE SCREEN (first screen — same code on server and client)
// ═══════════════════════════════════════════════════════════════════════════

private val SYNC_CODE_VALID_PATTERN = Regex("^[a-zA-Z0-9-]{1,24}$")

@Composable
fun SyncCodeScreen(
    modifier: Modifier = Modifier,
    onSyncCodeSubmitted: (String) -> Unit,
    onSkipSyncCode: () -> Unit
) {
    var syncCode by remember { mutableStateOf("") }
    var errorMessage by remember { mutableStateOf<String?>(null) }

    Column(
        modifier = modifier
            .fillMaxSize()
            .padding(32.dp),
        verticalArrangement = Arrangement.Center,
        horizontalAlignment = Alignment.CenterHorizontally
    ) {
        Text(
            text = "Sync Code",
            style = MaterialTheme.typography.headlineLarge,
            fontWeight = FontWeight.Bold,
            textAlign = TextAlign.Center
        )
        Spacer(modifier = Modifier.height(8.dp))
        Text(
            text = "Enter the same code on this device and the other device. Only devices with the same code can discover each other.",
            style = MaterialTheme.typography.bodyLarge,
            color = MaterialTheme.colorScheme.onSurfaceVariant,
            textAlign = TextAlign.Center
        )
        Spacer(modifier = Modifier.height(32.dp))

        OutlinedTextField(
            value = syncCode,
            onValueChange = {
                syncCode = it
                errorMessage = null
            },
            label = { Text("Sync code") },
            placeholder = { Text("e.g. store1 or mypos") },
            singleLine = true,
            isError = errorMessage != null,
            supportingText = errorMessage?.let { { Text(it) } },
            modifier = Modifier.fillMaxWidth()
        )
        Spacer(modifier = Modifier.height(24.dp))

        Button(
            onClick = {
                val trimmed = syncCode.trim()
                when {
                    trimmed.isBlank() -> errorMessage = "Enter a sync code"
                    !SYNC_CODE_VALID_PATTERN.matches(trimmed) -> errorMessage =
                        "Use only letters, numbers, and hyphens (max 24 characters)"
                    else -> onSyncCodeSubmitted(trimmed)
                }
            },
            modifier = Modifier.fillMaxWidth()
        ) {
            Text("Continue", fontWeight = FontWeight.Bold)
        }
        Spacer(modifier = Modifier.height(12.dp))
        OutlinedButton(
            onClick = onSkipSyncCode,
            modifier = Modifier.fillMaxWidth()
        ) {
            Text("Skip Sync Code")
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
                    "Runs the HTTP sync server. Other devices connect to this one. Only ONE device per store should be the main terminal.",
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
    val serverStoredCount by syncEngine.serverStoredCount.collectAsState(initial = 0)
    val latestServerMessage by syncEngine.serverLatestMessage.collectAsState(initial = null)
    val clientStatus by syncEngine.clientRequestStatus.collectAsState()
    val discoveredServers by syncEngine.discoveredServers.collectAsState()
    val showServerPicker by syncEngine.showServerSelectionDialog.collectAsState()
    var simpleValue by remember { mutableStateOf("") }
    var isSending by remember { mutableStateOf(false) }
    var showServerDisconnectedDialog by remember { mutableStateOf(false) }
    var isRediscovering by remember { mutableStateOf(false) }
    var rediscoveryAttempt by remember { mutableStateOf(0) }
    var rediscoveryCountdownSec by remember { mutableStateOf(0) }
    var showManualIpDialog by remember { mutableStateOf(false) }
    var manualIp by remember { mutableStateOf("") }
    var manualPort by remember { mutableStateOf("8080") }
    val scope = rememberCoroutineScope()
    val lifecycleOwner = LocalLifecycleOwner.current

    DisposableEffect(lifecycleOwner, syncEngine) {
        val observer = LifecycleEventObserver { _, event ->
            when (event) {
                Lifecycle.Event.ON_START -> syncEngine.setAppActive(true)
                Lifecycle.Event.ON_STOP -> syncEngine.setAppActive(false)
                else -> Unit
            }
        }
        lifecycleOwner.lifecycle.addObserver(observer)
        onDispose {
            lifecycleOwner.lifecycle.removeObserver(observer)
        }
    }
    val startRediscovery: () -> Unit = {
        scope.launch {
            isRediscovering = true
            showServerDisconnectedDialog = true
            showManualIpDialog = false
            for (attempt in 1..5) {
                rediscoveryAttempt = attempt
                rediscoveryCountdownSec = 0
                val found = syncEngine.tryRediscoverServerViaMdns()
                if (found) {
                    isRediscovering = false
                    showServerDisconnectedDialog = false
                    return@launch
                }
                if (attempt < 5) {
                    for (sec in 15 downTo 1) {
                        rediscoveryCountdownSec = sec
                        delay(1_000)
                    }
                }
            }
            isRediscovering = false
            rediscoveryCountdownSec = 0
            showManualIpDialog = true
        }
    }

    // If client remains in Discovering for too long, proactively show the recovery popup.
    LaunchedEffect(syncEngine.deviceRole, syncState) {
        if (syncEngine.deviceRole == DeviceRole.CLIENT && syncState is SyncState.Discovering) {
            delay(15_000)
            val stillDiscovering = syncEngine.state.value is SyncState.Discovering
            if (stillDiscovering && !showServerPicker && !isRediscovering && !showServerDisconnectedDialog && !showManualIpDialog) {
                startRediscovery()
            }
        }
    }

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

        HorizontalDivider()

        // ── Simple API (manual trigger only) ────────────────────────────
        Text(
            text = "Simple API",
            style = MaterialTheme.typography.titleMedium,
            fontWeight = FontWeight.SemiBold
        )

        if (syncEngine.deviceRole == DeviceRole.CLIENT) {
            OutlinedTextField(
                value = simpleValue,
                onValueChange = { simpleValue = it },
                label = { Text("Value to send") },
                placeholder = { Text("Type value") },
                singleLine = true,
                modifier = Modifier.fillMaxWidth()
            )
            Spacer(modifier = Modifier.height(8.dp))
            Button(
                onClick = {
                    scope.launch {
                        val valueToSend = simpleValue.trim()
                        if (valueToSend.isBlank() || isSending) return@launch

                        isSending = true
                        try {
                            val ok = syncEngine.sendSimpleValue(valueToSend)
                            if (!ok) {
                                startRediscovery()
                            }
                        } finally {
                            isSending = false
                        }
                    }
                },
                modifier = Modifier.fillMaxWidth(),
                enabled = !isSending && simpleValue.isNotBlank()
            ) {
                Row(
                    modifier = Modifier.fillMaxWidth(),
                    horizontalArrangement = Arrangement.Center,
                    verticalAlignment = Alignment.CenterVertically
                ) {
                    if (isSending) {
                        CircularProgressIndicator(
                            modifier = Modifier.size(18.dp),
                            strokeWidth = 2.dp,
                            color = MaterialTheme.colorScheme.onPrimary
                        )
                        Spacer(modifier = Modifier.width(8.dp))
                        Text("Sending...")
                    } else {
                        Text("Send to Server")
                    }
                }
            }
            Spacer(modifier = Modifier.height(8.dp))
            Text(
                text = "Client status: $clientStatus",
                style = MaterialTheme.typography.bodyMedium,
                color = MaterialTheme.colorScheme.onSurfaceVariant
            )
        } else {
            Card(
                modifier = Modifier.fillMaxWidth(),
                shape = RoundedCornerShape(8.dp),
                colors = CardDefaults.cardColors(containerColor = MaterialTheme.colorScheme.surfaceVariant)
            ) {
                Column(modifier = Modifier.padding(12.dp)) {
                    Text(
                        text = "Stored values on server: $serverStoredCount",
                        style = MaterialTheme.typography.bodyMedium,
                        fontWeight = FontWeight.SemiBold
                    )
                    Spacer(modifier = Modifier.height(4.dp))
                    Text(
                        text = "Latest value: ${latestServerMessage?.payload ?: "-"}",
                        style = MaterialTheme.typography.bodyMedium,
                        color = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                }
            }
        }

        if (showServerPicker && discoveredServers.isNotEmpty()) {
            AlertDialog(
                onDismissRequest = { },
                title = { Text("Select Server") },
                text = {
                    Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                        Text("Select one server to connect.")
                        discoveredServers.forEach { broker ->
                            OutlinedButton(
                                onClick = { syncEngine.selectDiscoveredServer(broker) },
                                modifier = Modifier.fillMaxWidth()
                            ) {
                                Column(
                                    modifier = Modifier.fillMaxWidth(),
                                    horizontalAlignment = Alignment.Start,
                                    verticalArrangement = Arrangement.spacedBy(2.dp)
                                ) {
                                    Text(
                                        text = broker.serverDeviceName?.takeIf { it.isNotBlank() } ?: broker.serviceName,
                                        fontWeight = FontWeight.SemiBold
                                    )
                                    Text(
                                        text = "${broker.host}:${broker.port}",
                                        style = MaterialTheme.typography.bodySmall,
                                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                                        fontFamily = FontFamily.Monospace
                                    )
                                    // Show both IPv4 and IPv6 when available
                                    if (broker.ipv4 != null && broker.ipv4 != broker.host) {
                                        Text(
                                            text = "IPv4: ${broker.ipv4}",
                                            style = MaterialTheme.typography.bodySmall,
                                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                                            fontFamily = FontFamily.Monospace
                                        )
                                    }
                                    if (broker.ipv6 != null && broker.ipv6 != broker.host) {
                                        Text(
                                            text = "IPv6: ${broker.ipv6}",
                                            style = MaterialTheme.typography.bodySmall,
                                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                                            fontFamily = FontFamily.Monospace
                                        )
                                    }
                                }
                            }
                        }
                    }
                },
                confirmButton = {}
            )
        }

        if (showServerDisconnectedDialog) {
            AlertDialog(
                onDismissRequest = {
                    if (!isRediscovering) showServerDisconnectedDialog = false
                },
                title = { Text("Server Disconnected") },
                text = {
                    if (isRediscovering) {
                        Text(
                            "Trying mDNS rediscovery...\n" +
                                "Attempt $rediscoveryAttempt/5\n" +
                                (if (rediscoveryCountdownSec > 0) "Next attempt in ${rediscoveryCountdownSec}s" else "Checking now...")
                        )
                    } else {
                        Text("Make sure the server is connected to LAN/Router and on the same network as client.")
                    }
                },
                confirmButton = {
                    if (isRediscovering) {
                        TextButton(onClick = { }) {
                            Text("Searching...")
                        }
                    } else {
                        TextButton(onClick = { startRediscovery() }) {
                            Text("Try Again")
                        }
                    }
                },
                dismissButton = {
                    if (!isRediscovering) {
                        TextButton(onClick = { showManualIpDialog = true }) {
                            Text("Enter Manual IP")
                        }
                    }
                }
            )
        }

        if (showManualIpDialog) {
            AlertDialog(
                onDismissRequest = { showManualIpDialog = false },
                title = { Text("Connect via Manual IP") },
                text = {
                    Column(verticalArrangement = Arrangement.spacedBy(8.dp)) {
                        Text("Enter server IP and port.")
                        OutlinedTextField(
                            value = manualIp,
                            onValueChange = { manualIp = it },
                            label = { Text("Server IP") },
                            placeholder = { Text("e.g. 192.168.1.100") },
                            singleLine = true,
                            modifier = Modifier.fillMaxWidth()
                        )
                        OutlinedTextField(
                            value = manualPort,
                            onValueChange = { manualPort = it },
                            label = { Text("Port") },
                            placeholder = { Text("8080") },
                            singleLine = true,
                            modifier = Modifier.fillMaxWidth()
                        )
                    }
                },
                confirmButton = {
                    TextButton(
                        onClick = {
                            scope.launch {
                                val port = manualPort.toIntOrNull() ?: 8080
                                val ok = syncEngine.connectToManualServer(manualIp.trim(), port)
                                if (ok) {
                                    showManualIpDialog = false
                                    showServerDisconnectedDialog = false
                                }
                            }
                        }
                    ) {
                        Text("Connect")
                    }
                },
                dismissButton = {
                    TextButton(onClick = { showManualIpDialog = false }) {
                        Text("Cancel")
                    }
                }
            )
        }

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
            if (broker.ipv4 != null && broker.ipv4 != broker.host) {
                InfoRow("IPv4", broker.ipv4)
            }
            if (broker.ipv6 != null && broker.ipv6 != broker.host) {
                InfoRow("IPv6", broker.ipv6)
            }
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
fun InfoRow(label: String, value: String) {
    Row(
        modifier = Modifier.fillMaxWidth(),
        horizontalArrangement = Arrangement.SpaceBetween
    ) {
        Text(label, style = MaterialTheme.typography.bodySmall, color = MaterialTheme.colorScheme.onSurfaceVariant)
        Text(value, style = MaterialTheme.typography.bodySmall, fontWeight = FontWeight.Medium, fontFamily = FontFamily.Monospace)
    }
}
