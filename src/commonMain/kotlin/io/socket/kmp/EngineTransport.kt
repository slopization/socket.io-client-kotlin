@file:OptIn(kotlin.io.encoding.ExperimentalEncodingApi::class)

package io.socket.kmp

import io.ktor.client.HttpClient
import io.ktor.client.plugins.websocket.DefaultClientWebSocketSession
import io.ktor.client.plugins.websocket.webSocketSession
import io.ktor.client.request.get
import io.ktor.client.request.post
import io.ktor.client.request.setBody
import io.ktor.client.statement.bodyAsText
import io.ktor.http.ContentType
import io.ktor.http.URLBuilder
import io.ktor.http.URLProtocol
import io.ktor.http.contentType
import io.ktor.http.encodedPath
import io.ktor.websocket.Frame
import io.ktor.websocket.close
import io.ktor.websocket.readBytes
import io.ktor.websocket.readText
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.withContext
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlin.io.encoding.Base64
import kotlin.random.Random

/** An Engine.IO v4 message, after removing the Engine.IO packet envelope. */
internal interface EngineConnection {
    val incoming: Flow<EnginePayload>
    val writable: Boolean
    suspend fun send(payload: EnginePayload)
    suspend fun close()
}

/** The supplied client must have Ktor's WebSockets plugin installed. */
internal class EngineConnector(private val httpClient: HttpClient) {
    private val previousWebSocketSucceeded = MutableStateFlow(false)

    suspend fun connect(endpoint: String, options: ClientOptions): EngineConnection {
        require(options.transports.isNotEmpty()) { "At least one Engine.IO transport is required" }
        var lastFailure: Throwable? = null
        val transports = if (options.rememberUpgrade && previousWebSocketSucceeded.value &&
            Transport.WebSocket in options.transports
        ) {
            listOf(Transport.WebSocket) + options.transports.filterNot { it == Transport.WebSocket }
        } else options.transports
        for (transport in transports) {
            try {
                val connected = withTimeoutOrNull(options.connectTimeout.inWholeMilliseconds) {
                    when (transport) {
                        Transport.WebSocket -> connectWebSocket(endpoint, options)
                        Transport.Polling -> connectPolling(endpoint, options)
                    }
                }
                if (connected != null) return connected
                lastFailure = IllegalStateException("Engine.IO $transport connection timed out")
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (failure: Throwable) {
                lastFailure = failure
            }
            if (transport == Transport.WebSocket) previousWebSocketSucceeded.value = false
        }
        throw lastFailure ?: IllegalStateException("No Engine.IO transport available")
    }

    private suspend fun connectWebSocket(endpoint: String, options: ClientOptions): EngineSession {
        val session = httpClient.webSocketSession(engineUrl(endpoint, options, Transport.WebSocket))
        try {
            val open = readOpenFrame(session.incoming.receive())
            return EngineSession(httpClient, endpoint, options, open, session, ::webSocketSucceeded, ::webSocketFailed)
                .also {
                    webSocketSucceeded()
                    it.startWebSocket()
                }
        } catch (failure: Throwable) {
            session.close()
            throw failure
        }
    }

    private suspend fun connectPolling(endpoint: String, options: ClientOptions): EngineSession {
        val response = httpClient.get(engineUrl(endpoint, options, Transport.Polling, cacheBust = true))
        require(response.status.value in 200..299) { "Engine.IO polling handshake HTTP ${response.status.value}" }
        val packets = response.bodyAsText().split(ENGINE_PACKET_SEPARATOR)
        val open = readOpenPacket(packets.first())
        previousWebSocketSucceeded.value = false
        return EngineSession(httpClient, endpoint, options, open, null, ::webSocketSucceeded, ::webSocketFailed).also { session ->
            for (packet in packets.drop(1)) session.acceptPollingPacket(packet)
            session.startPolling()
            if (options.upgrade && options.transports.contains(Transport.WebSocket) &&
                open.upgrades.contains("websocket")
            ) {
                session.startUpgrade()
            }
        }
    }

    private fun webSocketSucceeded() {
        previousWebSocketSucceeded.value = true
    }

    private fun webSocketFailed() {
        previousWebSocketSucceeded.value = false
    }
}

private const val ENGINE_PACKET_SEPARATOR: Char = '\u001e'

private data class EngineOpen(
    val sid: String,
    val upgrades: List<String>,
    val pingIntervalMillis: Long,
    val pingTimeoutMillis: Long,
)

private fun readOpenFrame(frame: Frame): EngineOpen = when (frame) {
    is Frame.Text -> readOpenPacket(frame.readText())
    else -> throw IllegalStateException("Engine.IO did not send a text OPEN packet")
}

private fun readOpenPacket(packet: String): EngineOpen {
    require(packet.startsWith('0')) { "Expected Engine.IO OPEN packet" }
    val data = Json.parseToJsonElement(packet.drop(1)).jsonObject
    val sid = data["sid"]?.jsonPrimitive?.content ?: error("Engine.IO OPEN has no sid")
    val upgrades = data["upgrades"]?.jsonArray?.map { it.jsonPrimitive.content } ?: emptyList()
    val interval = data["pingInterval"]?.jsonPrimitive?.content?.toLongOrNull()
        ?: error("Engine.IO OPEN has no pingInterval")
    val timeout = data["pingTimeout"]?.jsonPrimitive?.content?.toLongOrNull()
        ?: error("Engine.IO OPEN has no pingTimeout")
    require(interval > 0 && timeout > 0) { "Invalid Engine.IO heartbeat limits" }
    return EngineOpen(sid, upgrades, interval, timeout)
}

private fun engineUrl(
    endpoint: String,
    options: ClientOptions,
    transport: Transport,
    sid: String? = null,
    cacheBust: Boolean = false,
): String = URLBuilder(endpoint).apply {
    protocol = when (transport) {
        Transport.Polling -> if (protocol.name == "https" || protocol.name == "wss") URLProtocol.HTTPS else URLProtocol.HTTP
        Transport.WebSocket -> if (protocol.name == "https" || protocol.name == "wss") URLProtocol.WSS else URLProtocol.WS
    }
    encodedPath = options.enginePath.let { if (it.startsWith('/')) it else "/$it" }
    options.query.forEach { (key, value) -> parameters[key] = value }
    parameters["EIO"] = "4"
    parameters["transport"] = if (transport == Transport.Polling) "polling" else "websocket"
    if (sid != null) parameters["sid"] = sid
    if (cacheBust) parameters["t"] = Random.nextLong().toString(36)
}.buildString()

private class EngineSession(
    private val httpClient: HttpClient,
    private val endpoint: String,
    private val options: ClientOptions,
    private val open: EngineOpen,
    initialWebSocket: DefaultClientWebSocketSession?,
    private val onWebSocketSucceeded: () -> Unit,
    private val onWebSocketFailed: () -> Unit,
) : EngineConnection {
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
    private val messages = Channel<EnginePayload>(Channel.BUFFERED)
    private val sendMutex = Mutex()
    private val closeMutex = Mutex()
    private var websocket: DefaultClientWebSocketSession? = initialWebSocket
    private var pollJob: Job? = null
    private var readerJob: Job? = null
    private var heartbeatJob: Job? = null
    private var closed = false
    private var upgrading = false
    private var upgradeBarrier: CompletableDeferred<Unit>? = null

    override val incoming: Flow<EnginePayload> = messages.receiveAsFlow()
    override val writable: Boolean get() = !closed && !upgrading && !sendMutex.isLocked

    fun startWebSocket() {
        val socket = checkNotNull(websocket)
        resetHeartbeat()
        readerJob = scope.launch {
            try {
                for (frame in socket.incoming) acceptWebSocketFrame(frame)
                end(IllegalStateException("Engine.IO WebSocket closed"))
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (failure: Throwable) {
                end(failure)
            }
        }
    }

    fun startPolling() {
        resetHeartbeat()
        pollJob = scope.launch {
            try {
                while (!closed && !upgrading) {
                    val response = httpClient.get(
                        engineUrl(endpoint, options, Transport.Polling, open.sid, cacheBust = true)
                    )
                    check(response.status.value in 200..299) {
                        "Engine.IO polling HTTP ${response.status.value}"
                    }
                    for (packet in response.bodyAsText().split(ENGINE_PACKET_SEPARATOR)) {
                        acceptPollingPacket(packet)
                    }
                }
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (failure: Throwable) {
                end(failure)
            }
        }
    }

    fun startUpgrade() {
        scope.launch {
            var probe: DefaultClientWebSocketSession? = null
            val barrier = CompletableDeferred<Unit>()
            val active = sendMutex.withLock {
                if (closed) false else {
                    upgrading = true
                    upgradeBarrier = barrier
                    true
                }
            }
            if (!active) return@launch
            try {
                val succeeded = withTimeoutOrNull(options.connectTimeout.inWholeMilliseconds) {
                    probe = httpClient.webSocketSession(
                        engineUrl(endpoint, options, Transport.WebSocket, open.sid)
                    )
                    val candidate = checkNotNull(probe)
                    candidate.send(Frame.Text("2probe"))
                    val answer = candidate.incoming.receive()
                    check(answer is Frame.Text && answer.readText() == "3probe") {
                        "Engine.IO WebSocket upgrade probe failed"
                    }
                    // The server sends NOOP to finish the outstanding poll after PONG probe.
                    // Keep sendMutex free: an Engine.IO heartbeat may need it for PONG.
                    pollJob?.join()
                    sendMutex.withLock {
                        if (closed) return@withLock
                        candidate.send(Frame.Text("5"))
                        websocket = candidate
                        onWebSocketSucceeded()
                        probe = null
                        upgrading = false
                        upgradeBarrier = null
                        barrier.complete(Unit)
                        startWebSocket()
                    }
                    true
                }
                check(succeeded == true) { "Engine.IO WebSocket upgrade timed out" }
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (_: Throwable) {
                // A failed optional upgrade leaves the polling session usable.
                sendMutex.withLock {
                    upgrading = false
                    upgradeBarrier = null
                    barrier.complete(Unit)
                }
                if (!closed && pollJob?.isActive != true && websocket == null) startPolling()
            } finally {
                withContext(NonCancellable) { probe?.close() }
            }
        }
    }

    override suspend fun send(payload: EnginePayload) {
        while (true) {
            val waiting = sendMutex.withLock {
                check(!closed) { "Engine.IO connection is closed" }
                upgradeBarrier?.also { return@withLock it }
                val socket = websocket
                if (socket != null) {
                    when (payload) {
                        is EnginePayload.Text -> socket.send(Frame.Text("4${payload.text}"))
                        is EnginePayload.Binary -> socket.send(Frame.Binary(true, payload.bytes))
                    }
                } else {
                    val packet = when (payload) {
                        is EnginePayload.Text -> "4${payload.text}"
                        is EnginePayload.Binary -> "b${Base64.encode(payload.bytes)}"
                    }
                    postPolling(packet)
                }
                null
            }
            if (waiting == null) return
            waiting.await()
        }
    }

    private suspend fun postPolling(packet: String) {
        val response = httpClient.post(
            engineUrl(endpoint, options, Transport.Polling, open.sid, cacheBust = true)
        ) {
            contentType(ContentType.Text.Plain)
            setBody(packet)
        }
        check(response.status.value in 200..299) { "Engine.IO polling write HTTP ${response.status.value}" }
    }

    suspend fun acceptPollingPacket(packet: String) {
        if (packet.isEmpty() || closed) return
        when (packet.first()) {
            'b' -> messages.send(EnginePayload.Binary(Base64.decode(packet.drop(1))))
            '4' -> messages.send(EnginePayload.Text(packet.drop(1)))
            '2' -> {
                resetHeartbeat()
                scope.launch {
                    try {
                        sendControl("3${packet.drop(1)}")
                    } catch (cancelled: CancellationException) {
                        throw cancelled
                    } catch (failure: Throwable) {
                        end(failure)
                    }
                }
            }
            '1' -> {
                val failure = IllegalStateException("Engine.IO server closed session")
                end(failure)
                throw failure
            }
            '6' -> Unit // NOOP, commonly sent while upgrading.
            else -> {
                val failure = IllegalStateException("Unexpected Engine.IO packet: ${packet.first()}")
                end(failure)
                throw failure
            }
        }
    }

    private suspend fun acceptWebSocketFrame(frame: Frame) {
        when (frame) {
            is Frame.Text -> {
                val packet = frame.readText()
                if (packet.isNotEmpty()) when (packet.first()) {
                    '4' -> messages.send(EnginePayload.Text(packet.drop(1)))
                    '2' -> {
                        resetHeartbeat()
                        sendControl("3${packet.drop(1)}")
                    }
                    '1' -> end(IllegalStateException("Engine.IO server closed session"))
                    '6', '3' -> Unit
                    else -> throw IllegalStateException("Unexpected Engine.IO packet: ${packet.first()}")
                }
            }
            is Frame.Binary -> messages.send(EnginePayload.Binary(frame.readBytes()))
            is Frame.Close -> end(IllegalStateException("Engine.IO WebSocket closed"))
            else -> Unit // WebSocket control frames are handled by Ktor.
        }
    }

    private suspend fun sendControl(packet: String) {
        sendMutex.withLock {
            if (closed) return
            val socket = websocket
            if (socket != null) socket.send(Frame.Text(packet)) else postPolling(packet)
        }
    }

    private fun resetHeartbeat() {
        heartbeatJob?.cancel()
        heartbeatJob = scope.launch {
            delay(open.pingIntervalMillis + open.pingTimeoutMillis)
            end(IllegalStateException("Engine.IO ping timeout"))
        }
    }

    override suspend fun close() {
        try {
            withTimeoutOrNull(1_000) {
                sendMutex.withLock {
                    if (!closed) {
                        try {
                            val socket = websocket
                            if (socket != null) socket.send(Frame.Text("1")) else postPolling("1")
                        } catch (_: Throwable) {
                            // A closed transport cannot acknowledge a close packet.
                        }
                    }
                }
            }
        } finally {
            withContext(NonCancellable) { end(null) }
        }
    }

    private suspend fun end(cause: Throwable?) {
        closeMutex.withLock {
            if (closed) return
            closed = true
            if (cause != null && websocket != null) onWebSocketFailed()
            upgradeBarrier?.complete(Unit)
            messages.close(cause)
            try {
                websocket?.close()
            } finally {
                scope.cancel()
            }
        }
    }
}
