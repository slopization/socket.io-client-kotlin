package io.socket.kmp.testapp

import android.app.Activity
import android.graphics.Color
import android.os.Bundle
import android.text.InputType
import android.view.Gravity
import android.view.View
import android.widget.Button
import android.widget.EditText
import android.widget.LinearLayout
import android.widget.ScrollView
import android.widget.TextView
import io.socket.kmp.AckOptions
import io.socket.kmp.ClientOptions
import io.socket.kmp.ConnectionRejectedException
import io.socket.kmp.DefaultSocketIoParser
import io.socket.kmp.EmitResult
import io.socket.kmp.LifecycleEvent
import io.socket.kmp.NamespaceOptions
import io.socket.kmp.ReconnectionPolicy
import io.socket.kmp.Socket
import io.socket.kmp.SocketIoClient
import io.socket.kmp.SocketIoPacket
import io.socket.kmp.SocketIoPacketDecoder
import io.socket.kmp.SocketIoParser
import io.socket.kmp.SocketIoPayload
import io.socket.kmp.SocketValue
import io.socket.kmp.Transport
import io.socket.kmp.VolatileResult
import io.socket.kmp.socketIoClient
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.filterIsInstance
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds
import java.util.concurrent.atomic.AtomicInteger

class MainActivity : Activity() {
    private val activityScope = CoroutineScope(SupervisorJob() + Dispatchers.Main)
    private lateinit var endpointInput: EditText
    private lateinit var runButton: Button
    private lateinit var summary: TextView
    private lateinit var results: LinearLayout
    private var runJob: Job? = null

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        setContentView(buildContent())

        endpointInput.setText(intent.getStringExtra(EXTRA_ENDPOINT) ?: DEFAULT_ENDPOINT)
        runButton.setOnClickListener { runAll() }
        if (intent.getBooleanExtra(EXTRA_AUTORUN, false)) {
            endpointInput.post { runAll() }
        }
    }

    override fun onDestroy() {
        activityScope.cancel()
        super.onDestroy()
    }

    private fun buildContent(): View {
        val density = resources.displayMetrics.density
        fun dp(value: Int) = (value * density).toInt()

        val content = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            setPadding(dp(20), dp(24), dp(20), dp(24))
        }
        content.addView(TextView(this).apply {
            text = "Socket.IO Kotlin live test"
            textSize = 24f
            setTextColor(Color.rgb(20, 24, 32))
        })
        content.addView(TextView(this).apply {
            text = "Native Android app using this repository's common Kotlin client"
            textSize = 14f
            setTextColor(Color.DKGRAY)
            setPadding(0, dp(4), 0, dp(16))
        })
        endpointInput = EditText(this).apply {
            hint = "Socket.IO endpoint"
            inputType = InputType.TYPE_CLASS_TEXT or InputType.TYPE_TEXT_VARIATION_URI
            setSingleLine(true)
            contentDescription = "Socket.IO endpoint"
        }
        content.addView(endpointInput, LinearLayout.LayoutParams.MATCH_PARENT, LinearLayout.LayoutParams.WRAP_CONTENT)
        runButton = Button(this).apply {
            text = "Run live scenarios"
            contentDescription = "Run live scenarios"
        }
        content.addView(runButton, LinearLayout.LayoutParams.MATCH_PARENT, LinearLayout.LayoutParams.WRAP_CONTENT)
        summary = TextView(this).apply {
            text = "Ready"
            textSize = 16f
            gravity = Gravity.CENTER_VERTICAL
            setPadding(0, dp(14), 0, dp(8))
            contentDescription = "Test summary"
        }
        content.addView(summary)
        results = LinearLayout(this).apply {
            orientation = LinearLayout.VERTICAL
            contentDescription = "Scenario results"
        }
        content.addView(results)

        return ScrollView(this).apply { addView(content) }
    }

    private fun runAll() {
        if (runJob?.isActive == true) return
        val endpoint = endpointInput.text.toString().trim().trimEnd('/')
        if (!endpoint.startsWith("http://") && !endpoint.startsWith("https://")) {
            summary.text = "Enter an http:// or https:// endpoint"
            summary.setTextColor(Color.RED)
            return
        }

        results.removeAllViews()
        runButton.isEnabled = false
        endpointInput.isEnabled = false
        summary.text = "Running 6 scenarios…"
        summary.setTextColor(Color.DKGRAY)
        runJob = activityScope.launch {
            val scenarios: List<Pair<String, suspend () -> String>> = listOf(
                "Direct WebSocket + ACKs" to { directWebSocketAndAcks(endpoint) },
                "Polling → WebSocket upgrade" to { pollingUpgrade(endpoint) },
                "Auth + namespace + buffering" to { namespaceAuthAndBuffering(endpoint) },
                "Reconnect after transport loss" to { reconnect(endpoint) },
                "Outgoing listener + custom parser" to { outgoingListenerAndParser(endpoint) },
                "Remember WebSocket upgrade" to { rememberUpgrade(endpoint) },
            )
            var passed = 0
            scenarios.forEachIndexed { index, (name, scenario) ->
                addResult(name, "RUNNING", Color.rgb(180, 110, 0))
                val outcome = runCatching { withContext(Dispatchers.Default) { scenario() } }
                results.removeViewAt(results.childCount - 1)
                outcome.fold(
                    onSuccess = {
                        passed++
                        addResult(name, "PASS\n$it", Color.rgb(0, 120, 70))
                    },
                    onFailure = { addResult(name, "FAIL\n${it.conciseMessage()}", Color.rgb(190, 30, 45)) },
                )
                summary.text = "${index + 1}/${scenarios.size} complete"
            }
            summary.text = "$passed/${scenarios.size} scenarios passed"
            summary.setTextColor(if (passed == scenarios.size) Color.rgb(0, 120, 70) else Color.rgb(190, 30, 45))
            summary.contentDescription = "Test summary: ${summary.text}"
            runButton.isEnabled = true
            endpointInput.isEnabled = true
        }
    }

    private fun addResult(name: String, detail: String, color: Int) {
        val density = resources.displayMetrics.density
        results.addView(TextView(this).apply {
            text = "$name\n$detail"
            textSize = 15f
            setTextColor(color)
            setPadding(0, (12 * density).toInt(), 0, (12 * density).toInt())
            contentDescription = "$name: $detail"
        })
    }

    private suspend fun directWebSocketAndAcks(endpoint: String): String = withClient(
        endpoint,
        ClientOptions(transports = listOf(Transport.WebSocket), upgrade = false),
    ) { client ->
        val socket = client.socket()
        val connection = withTimeout(TEST_TIMEOUT_MS) { socket.connect() }
        check(transport(socket) == "websocket") { "Server did not report WebSocket transport" }

        val unicode = json("한글 🧪 café")
        check(socket.emitWithAck("echo", listOf(unicode)) == listOf(unicode)) { "Unicode ACK changed payload" }
        val falseValue = json(false)
        check(socket.emitWithAck("echo", listOf(falseValue)) == listOf(falseValue)) { "Boolean ACK changed payload" }
        val binary = SocketValue.Binary(byteArrayOf(0, 1, 2, 127, -1))
        check(socket.emitWithAck("binary", listOf(binary)) == listOf(binary)) { "Binary ACK changed bytes" }
        "id=${connection.id.take(8)}…; Unicode, boolean, and 5-byte binary ACKs matched"
    }

    private suspend fun pollingUpgrade(endpoint: String): String = withClient(
        endpoint,
        ClientOptions(transports = listOf(Transport.Polling, Transport.WebSocket), upgrade = true),
    ) { client ->
        val socket = client.socket()
        withTimeout(TEST_TIMEOUT_MS) { socket.connect() }
        val finalTransport = withTimeout(UPGRADE_TIMEOUT_MS) {
            var active: String
            do {
                active = transport(socket)
                if (active != "websocket") delay(100)
            } while (active != "websocket")
            active
        }
        val history = (socket.emitWithAck("transportHistory").singleOrNull() as? SocketValue.Array)
            ?.values
            ?.mapNotNull { ((it as? SocketValue.Json)?.value as? JsonPrimitive)?.content }
            ?: error("Server did not return transport history")
        check(history.firstOrNull() == "polling" && history.lastOrNull() == "websocket") {
            "Unexpected transport history: $history"
        }
        "server observed ${history.joinToString(" → ")}; final=$finalTransport"
    }

    private suspend fun namespaceAuthAndBuffering(endpoint: String): String = withClient(
        endpoint,
        ClientOptions(query = mapOf("android" to "한글 & ready")),
    ) { client ->
        val root = client.socket()
        val parity = client.socket(
            "/parity",
            NamespaceOptions(auth = { buildJsonObject { put("token", "secret") } }),
        )
        val buffered = async(start = CoroutineStart.UNDISPATCHED) {
            parity.emitWithAck("sequence", listOf(json("buffered")))
        }
        check(root.connect().id.isNotBlank())
        parity.connect()
        check(buffered.await() == listOf(json(1))) { "Buffered event was not delivered first" }
        check(parity.emitWithAck("sequence", listOf(json("live"))) == listOf(json(2))) {
            "Post-connect event ordering changed"
        }

        val rootEngine = root.emitWithAck("engineId").single()
        check(parity.emitWithAck("engineId").single() == rootEngine) { "Namespaces did not share Engine.IO" }
        val handshake = parity.emitWithAck("handshake").single() as? SocketValue.Object
            ?: error("Handshake ACK was not an object")
        val auth = handshake.values["auth"] as? SocketValue.Object ?: error("Missing auth object")
        val query = handshake.values["query"] as? SocketValue.Object ?: error("Missing query object")
        check(auth.values["token"] == json("secret")) { "Namespace auth token was lost" }
        check(query.values["android"] == json("한글 & ready")) { "Encoded query changed" }

        val incomingAck = CompletableDeferred<List<SocketValue>>()
        parity.on("needsAck") { event ->
            activityScope.launch(Dispatchers.Default) {
                event.ack?.reply(listOf(json("android-answer"))) ?: error("Server event had no ACK")
            }
        }
        parity.on("replySeen") { incomingAck.complete(it.args) }
        parity.emit("requestServerAck")
        // The server enables connection state recovery, which appends an offset argument.
        check(withTimeout(TEST_TIMEOUT_MS) { incomingAck.await() }.firstOrNull() == json("android-answer")) {
            "Incoming server ACK reply did not round-trip"
        }

        val denied = client.socket("/denied")
        val rejected = runCatching { denied.connect() }.exceptionOrNull()
        check(rejected is ConnectionRejectedException && rejected.message == "auth failed") {
            "Denied namespace did not expose middleware rejection"
        }
        "shared engine; auth/query intact; buffered order 1→2; incoming ACK; denial surfaced"
    }

    private suspend fun reconnect(endpoint: String): String = withClient(
        endpoint,
        ClientOptions(
            transports = listOf(Transport.WebSocket),
            upgrade = false,
            reconnection = ReconnectionPolicy(
                maxAttempts = 5,
                initialDelay = 100.milliseconds,
                maxDelay = 1.seconds,
                jitter = 0.0,
            ),
        ),
    ) { client ->
        val socket = client.socket()
        val initial = withTimeout(TEST_TIMEOUT_MS) { socket.connect() }
        val reconnectAttempt = CompletableDeferred<Int>()
        socket.onLifecycle { event ->
            if (event is LifecycleEvent.ReconnectAttempt) reconnectAttempt.complete(event.attempt)
        }
        check(socket.emit("forceDisconnect") == EmitResult.AcceptedForWrite)
        val attempt = withTimeout(TEST_TIMEOUT_MS) { reconnectAttempt.await() }
        val reconnected = withTimeout(TEST_TIMEOUT_MS) {
            socket.state.filterIsInstance<io.socket.kmp.SocketState.Connected>()
                .first { it.connection.generation > initial.generation }
                .connection
        }
        check(socket.emitWithAck("echo", listOf(json("after-reconnect"))) == listOf(json("after-reconnect")))
        "attempt=$attempt; generation ${initial.generation}→${reconnected.generation}; post-reconnect ACK matched"
    }

    private suspend fun outgoingListenerAndParser(endpoint: String): String {
        val parser = TrackingParser()
        return withClient(
            endpoint,
            ClientOptions(transports = listOf(Transport.WebSocket), parser = parser, maxBinaryAttachments = 16),
        ) { client ->
            val socket = client.socket()
            val observed = mutableListOf<String>()
            val subscription = socket.onAnyOutgoing { observed += it.name }
            check(socket.emitVolatile("dropped") == VolatileResult.Dropped)
            check(observed.isEmpty()) { "Dropped volatile event reached outgoing listener" }
            withTimeout(TEST_TIMEOUT_MS) { socket.connect() }

            val unicode = json("parser 🧪")
            check(socket.emitWithAck("echo", listOf(unicode)) == listOf(unicode))
            val binary = SocketValue.Binary(byteArrayOf(0, 1, 2, 127, -1))
            check(socket.emitWithAck("binary", listOf(binary)) == listOf(binary))
            check(observed == listOf("echo", "binary")) { "Outgoing events differed: $observed" }
            check(parser.encoded.get() >= 3 && parser.decoded.get() >= 3) {
                "Custom parser was not used in both directions"
            }
            check(parser.decoderLimit.get() == 16) { "Custom parser missed the attachment limit" }
            subscription.dispose()
            "observed echo + binary; custom parser encoded=${parser.encoded.get()}, decoded=${parser.decoded.get()}"
        }
    }

    private suspend fun rememberUpgrade(endpoint: String): String = withClient(
        endpoint,
        ClientOptions(
            rememberUpgrade = true,
            reconnection = ReconnectionPolicy(initialDelay = 100.milliseconds, maxDelay = 1.seconds, jitter = 0.0),
        ),
    ) { client ->
        val socket = client.socket()
        withTimeout(TEST_TIMEOUT_MS) { socket.connect() }
        check(transportHistory(socket).firstOrNull() == "polling") { "Initial connection did not use polling" }
        withTimeout(UPGRADE_TIMEOUT_MS) {
            while (transport(socket) != "websocket") delay(100)
        }

        socket.disconnect()
        val second = withTimeout(TEST_TIMEOUT_MS) { socket.connect() }
        check(transportHistory(socket) == listOf("websocket")) { "WebSocket was not remembered" }

        socket.emitWithAck("forceDisconnect")
        withTimeout(TEST_TIMEOUT_MS) {
            socket.state.filterIsInstance<io.socket.kmp.SocketState.Connected>()
                .first { it.connection.generation > second.generation }
        }
        check(transportHistory(socket).firstOrNull() == "polling") {
            "Transport error did not restore polling-first selection"
        }
        "polling → upgraded WebSocket → direct WebSocket → polling after transport loss"
    }

    private suspend fun transportHistory(socket: Socket): List<String> =
        (socket.emitWithAck("transportHistory").singleOrNull() as? SocketValue.Array)
            ?.values
            ?.mapNotNull { ((it as? SocketValue.Json)?.value as? JsonPrimitive)?.content }
            ?: error("Server did not return transport history")

    private suspend fun transport(socket: Socket): String {
        val value = socket.emitWithAck(
            "transport",
            options = AckOptions(attemptTimeout = 3.seconds, totalTimeout = 5.seconds),
        ).singleOrNull() as? SocketValue.Json ?: error("Missing transport ACK")
        return (value.value as? JsonPrimitive)?.content ?: error("Transport ACK was not text")
    }

    private suspend fun <T> withClient(
        endpoint: String,
        options: ClientOptions,
        block: suspend CoroutineScope.(SocketIoClient) -> T,
    ): T = kotlinx.coroutines.coroutineScope {
        val client = socketIoClient(endpoint, this, options)
        try {
            withTimeout(SCENARIO_TIMEOUT_MS) { block(client) }
        } finally {
            client.close()
        }
    }

    private fun json(value: String) = SocketValue.Json(JsonPrimitive(value))
    private fun json(value: Boolean) = SocketValue.Json(JsonPrimitive(value))
    private fun json(value: Int) = SocketValue.Json(JsonPrimitive(value))

    private fun Throwable.conciseMessage(): String {
        val root = generateSequence(this) { it.cause }.last()
        return root.message?.take(180) ?: root::class.simpleName.orEmpty()
    }

    companion object {
        const val EXTRA_AUTORUN = "autorun"
        const val EXTRA_ENDPOINT = "endpoint"
        const val DEFAULT_ENDPOINT = "http://10.0.2.2:3000"
        const val TEST_TIMEOUT_MS = 15_000L
        const val UPGRADE_TIMEOUT_MS = 10_000L
        const val SCENARIO_TIMEOUT_MS = 35_000L
    }
}

private class TrackingParser : SocketIoParser {
    val encoded = AtomicInteger()
    val decoded = AtomicInteger()
    val decoderLimit = AtomicInteger()

    override fun encode(packet: SocketIoPacket): List<SocketIoPayload> {
        encoded.incrementAndGet()
        return DefaultSocketIoParser.encode(packet)
    }

    override fun createDecoder(maxBinaryAttachments: Int): SocketIoPacketDecoder {
        decoderLimit.set(maxBinaryAttachments)
        val delegate = DefaultSocketIoParser.createDecoder(maxBinaryAttachments)
        return object : SocketIoPacketDecoder {
            override fun add(payload: SocketIoPayload): SocketIoPacket? = delegate.add(payload)?.also {
                decoded.incrementAndGet()
            }

            override fun reset() = delegate.reset()
        }
    }
}
