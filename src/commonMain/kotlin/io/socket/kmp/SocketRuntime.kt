package io.socket.kmp

import io.ktor.client.HttpClient
import io.ktor.client.plugins.cookies.HttpCookies
import io.ktor.client.plugins.websocket.WebSockets
import io.ktor.http.Url
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.serialization.json.JsonPrimitive
import kotlin.concurrent.Volatile
import kotlin.math.min
import kotlin.random.Random

private class EngineWriteException(cause: Throwable? = null) :
    SocketIoException("Engine.IO transport write failed", cause)

private class ClientClosedException(cause: Throwable? = null) :
    SocketIoException("Socket.IO client is closed", cause)

internal class SocketIoClientImpl(
    private val endpoint: String,
    internal val scope: CoroutineScope,
    internal val options: ClientOptions,
    suppliedClient: HttpClient?,
    private val connectorOverride: (suspend (String, ClientOptions) -> EngineConnection)? = null,
) : SocketIoClient {
    init {
        val path = Url(endpoint).encodedPath
        require(path.isEmpty() || path == "/") {
            "The endpoint path '$path' would be ignored: pass the namespace to socket() " +
                "or set ClientOptions.enginePath"
        }
    }

    private val ownsHttpClient = suppliedClient == null

    // Cookies keep load-balancer sticky sessions working across polling requests.
    private val httpClient = suppliedClient ?: HttpClient {
        install(WebSockets)
        install(HttpCookies)
    }
    private val connector = EngineConnector(httpClient)
    private val sockets = MutableStateFlow<Map<String, SocketImpl>>(emptyMap())
    private val openMutex = Mutex()
    @Volatile private var engine: EngineConnection? = null
    private var reader: Job? = null
    private var reconnectJob: Job? = null

    /** Guarded by [openMutex]; true from scheduling a reconnect loop until it settles. */
    private var reconnectRunning = false

    /** An Engine.IO connection attempt in progress, cancelled by [close]. */
    @Volatile private var opening: Job? = null
    @Volatile private var closed = false

    @Volatile internal var engineGeneration: Long = 0
        private set

    internal val isClosed: Boolean get() = closed

    override fun socket(namespace: String, options: NamespaceOptions): Socket {
        require(namespace.startsWith('/')) { "Namespace must start with '/'" }
        require(options.maxBufferedEvents > 0) { "maxBufferedEvents must be positive" }
        while (true) {
            val old = sockets.value
            old[namespace]?.let { return it }
            val created = SocketImpl(namespace, options, this)
            if (sockets.compareAndSet(old, old + (namespace to created))) return created
        }
    }

    internal suspend fun ensureEngine() {
        openMutex.withLock {
            if (closed) throw ClientClosedException()
            if (engine != null) return
            val connected = try {
                coroutineScope {
                    val attempt = async {
                        connectorOverride?.invoke(endpoint, options) ?: connector.connect(endpoint, options)
                    }
                    opening = attempt
                    try {
                        attempt.await()
                    } finally {
                        opening = null
                    }
                }
            } catch (cancelled: CancellationException) {
                // The caller is still active, so close() cancelled the attempt.
                currentCoroutineContext().ensureActive()
                throw ClientClosedException(cancelled)
            }
            if (closed) {
                runCatching { connected.close() }
                throw ClientClosedException()
            }
            engine = connected
            engineGeneration++
            val generation = engineGeneration
            reader = scope.launch {
                var decoder: SocketIoPacketDecoder? = null
                try {
                    val activeDecoder = options.parser.createDecoder(options.maxBinaryAttachments)
                    decoder = activeDecoder
                    connected.incoming.collect { payload ->
                        activeDecoder.add(payload.toPublic())?.toInternal()?.let { packet ->
                            sockets.value[packet.namespace]?.receive(packet, generation)
                        }
                    }
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (_: Throwable) {
                    // A failed transport is reflected through the socket state below.
                } finally {
                    runCatching { decoder?.reset() }
                    transportEnded(connected)
                }
            }
        }
    }

    internal suspend fun send(packet: SocketPacket) {
        val payloads = options.parser.encode(packet.toPublic()).map(SocketIoPayload::toInternal)
        require(payloads.isNotEmpty()) { "Socket.IO parser returned no payloads" }
        val current = engine ?: throw EngineWriteException()
        try {
            // The engine keeps one packet's payloads together and batches concurrent writes.
            current.sendAll(payloads)
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (error: Throwable) {
            closeAfterWriteFailure(current)
            throw EngineWriteException(error)
        }
    }

    private fun closeAfterWriteFailure(failed: EngineConnection) {
        scope.launch {
            runCatching { failed.close() }
            transportEnded(failed)
        }
    }

    internal val writable: Boolean get() = engine?.writable == true
    internal val available: Boolean get() = engine != null

    internal suspend fun releaseEngineIfIdle() {
        if (sockets.value.values.any { it.wantsConnection }) return
        openMutex.withLock {
            if (sockets.value.values.any { it.wantsConnection }) return
            val current = engine
            engine = null
            current?.close()
        }
    }

    private suspend fun transportEnded(ended: EngineConnection) {
        openMutex.withLock {
            if (engine !== ended) return
            engine = null
        }
        runCatching { ended.close() }
        if (closed) return
        sockets.value.values.forEach { it.transportEnded() }
        startReconnect()
    }

    /** Starts the reconnect loop unless one is already running; the loop settles under [openMutex]. */
    internal suspend fun startReconnect() {
        val policy = options.reconnection ?: return
        openMutex.withLock {
            if (closed || reconnectRunning || sockets.value.values.none { it.wantsConnection }) return
            reconnectRunning = true
            reconnectJob = scope.launch { reconnect(policy) }
        }
    }

    /**
     * Ends the loop when there is nothing left to reconnect. Decided under [openMutex] so a
     * transport that ends right after this check starts a new loop instead of being missed.
     */
    private suspend fun settleReconnect(): Boolean = openMutex.withLock {
        val settled = closed || engine != null || sockets.value.values.none { it.wantsConnection }
        if (settled) reconnectRunning = false
        settled
    }

    private suspend fun reconnect(policy: ReconnectionPolicy) {
        val self = currentCoroutineContext()[Job]
        try {
            val initialMs = policy.initialDelay.inWholeMilliseconds.coerceAtLeast(0)
            var attempt = 0
            var waitMs = initialMs
            while (true) {
                if (settleReconnect()) return
                attempt++
                if (policy.maxAttempts != null && attempt > policy.maxAttempts) {
                    openMutex.withLock { reconnectRunning = false }
                    val error = SocketIoException("Reconnection exhausted after ${policy.maxAttempts} attempts")
                    sockets.value.values.forEach { it.reconnectFailed(error) }
                    return
                }
                val spread = (waitMs * policy.jitter.coerceIn(0.0, 1.0)).toLong()
                delay((waitMs + Random.nextLong(-spread, spread + 1)).coerceAtLeast(0))
                if (closed || sockets.value.values.none { it.wantsConnection }) continue
                // Reported when the attempt starts, after the backoff delay, as in socket.io-client.
                sockets.value.values.forEach { it.reconnecting(attempt) }
                try {
                    ensureEngine()
                    for (socket in sockets.value.values.filter { it.wantsConnection }) {
                        try {
                            socket.sendConnectOrFail()
                        } catch (cancelled: CancellationException) {
                            throw cancelled
                        } catch (failure: EngineWriteException) {
                            throw failure
                        } catch (_: Throwable) {
                            // Only that namespace failed; the others still need their CONNECT.
                        }
                    }
                    // The loop settles on its next check unless the new transport already ended.
                    attempt = 0
                    waitMs = initialMs
                } catch (cancelled: CancellationException) {
                    throw cancelled
                } catch (_: Throwable) {
                    waitMs = min((waitMs * 2).coerceAtLeast(1), policy.maxDelay.inWholeMilliseconds.coerceAtLeast(1))
                }
            }
        } finally {
            withContext(NonCancellable) {
                openMutex.withLock { if (reconnectJob === self) reconnectRunning = false }
            }
        }
    }

    override suspend fun close() {
        if (closed) return
        closed = true
        // Cancel before taking openMutex: a connection attempt holds it for up to connectTimeout.
        opening?.cancel()
        reconnectJob?.cancel()
        openMutex.withLock {
            sockets.value.values.forEach { it.close() }
            val current = engine
            engine = null
            reader?.cancel()
            current?.close()
            if (ownsHttpClient) httpClient.close()
        }
    }

    internal fun reportListenerError(error: Throwable) {
        runCatching { options.onListenerError?.invoke(error) }
    }
}

private data class EventListener(val name: String?, val callback: (IncomingEvent) -> Unit)

private data class OutgoingPacket(
    val packet: SocketPacket,
    val written: CompletableDeferred<Unit>? = null,
)

private data class AckWaiter(
    val result: CompletableDeferred<List<SocketValue>>,
    val written: CompletableDeferred<Unit>,
)

private class TerminalAckException(message: String, cause: Throwable? = null) : SocketIoException(message, cause)

internal class SocketImpl(
    private val namespace: String,
    private val options: NamespaceOptions,
    private val client: SocketIoClientImpl,
) : Socket {
    private val mutableState = MutableStateFlow<SocketState>(SocketState.Disconnected)
    override val state: StateFlow<SocketState> = mutableState.asStateFlow()
    private val listeners = MutableStateFlow<List<EventListener>>(emptyList())
    private val outgoingListeners = MutableStateFlow<List<(OutgoingEvent) -> Unit>>(emptyList())
    private val lifecycleListeners = MutableStateFlow<List<(LifecycleEvent) -> Unit>>(emptyList())

    /** Guards socket state. Never held across a network write or user code. */
    private val lock = Mutex()

    /** Orders this namespace's writes. Incoming packets never wait for it. */
    private val sendOrder = Mutex()

    /** Orders ACK emits that may be retried, as socket.io-client's retry queue does. */
    private val ackOrder = Mutex()
    private val outgoing = ArrayDeque<OutgoingPacket>()
    private val incomingBeforeConnect = ArrayDeque<Pair<SocketPacket, Long>>()
    private val ackWaiters = mutableMapOf<Int, AckWaiter>()
    private var nextAckId = 0
    private var pendingConnect: CompletableDeferred<Connection>? = null
    @Volatile private var desired = false
    private var sentConnectGeneration = -1L
    private var connectionGeneration = 0L
    private var recoveryPid: String? = null
    private var recoveryOffset: String? = null
    private var drainingIncoming = false

    internal val wantsConnection: Boolean get() = desired

    override suspend fun connect(): Connection {
        check(mutableState.value != SocketState.Closed) { "Socket is closed" }
        val existing = (mutableState.value as? SocketState.Connected)?.connection
        if (existing != null) return existing
        val pending = lock.withLock {
            desired = true
            val current = pendingConnect?.takeUnless { it.isCompleted } ?: CompletableDeferred<Connection>().also {
                pendingConnect = it
            }
            if (mutableState.value !is SocketState.Reconnecting) mutableState.value = SocketState.Connecting
            current
        }
        val engineReady = try {
            client.ensureEngine()
            true
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (error: Throwable) {
            if (client.isClosed || client.options.reconnection == null) {
                failPendingConnect(pending, error)
            } else {
                client.startReconnect()
            }
            false
        }
        if (engineReady) {
            try {
                sendConnectOrFail()
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (_: Throwable) {
                // A failed auth callback already failed this namespace; a failed write ends the
                // transport, whose handling reconnects or fails the pending connect.
            }
        }
        return try {
            withTimeout(client.options.connectTimeout.inWholeMilliseconds.coerceAtLeast(1)) { pending.await() }
        } catch (error: TimeoutCancellationException) {
            if (failPendingConnect(pending, error)) client.releaseEngineIfIdle()
            throw error
        }
    }

    /** Returns whether [pending] was still the current attempt and has now failed. */
    private suspend fun failPendingConnect(pending: CompletableDeferred<Connection>, error: Throwable): Boolean {
        val failed = lock.withLock {
            if (pendingConnect !== pending || pending.isCompleted) return@withLock false
            desired = false
            sentConnectGeneration = -1
            mutableState.value = SocketState.Failed(error)
            pending.completeExceptionally(error)
            true
        }
        if (failed) notifyLifecycle(LifecycleEvent.ConnectFailed(error))
        return failed
    }

    /**
     * Sends CONNECT for the current transport. A failing auth callback fails this namespace;
     * a transport write failure is rethrown as [EngineWriteException].
     */
    internal suspend fun sendConnectOrFail() {
        try {
            sendConnect()
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (error: EngineWriteException) {
            throw error
        } catch (error: Throwable) {
            failNamespace(SocketIoException("Namespace connect failed for $namespace", error))
            throw error
        }
    }

    private suspend fun sendConnect() {
        val generation = client.engineGeneration
        if (lock.withLock { !desired || sentConnectGeneration == generation }) return
        // Auth runs without socket locks so it may use this socket.
        val auth = options.auth?.invoke()
        sendOrder.withLock {
            val packet = lock.withLock {
                if (!desired || sentConnectGeneration == generation || generation != client.engineGeneration) return
                val data = mutableMapOf<String, SocketValue>()
                val pid = recoveryPid
                val offset = recoveryOffset
                if (pid != null && offset != null) {
                    data["pid"] = SocketValue.Json(JsonPrimitive(pid))
                    data["offset"] = SocketValue.Json(JsonPrimitive(offset))
                }
                // Auth fields take precedence, as in socket.io-client.
                auth?.forEach { (key, value) -> data[key] = SocketValue.Json(value) }
                SocketPacket(PacketType.CONNECT, namespace, data = SocketValue.Object(data))
            }
            client.send(packet)
            lock.withLock { sentConnectGeneration = generation }
        }
    }

    override suspend fun disconnect() {
        val wasConnected = mutableState.value is SocketState.Connected
        lock.withLock {
            desired = false
            sentConnectGeneration = -1
            recoveryPid = null
            recoveryOffset = null
            drainingIncoming = false
            val error = TerminalAckException("Namespace disconnected")
            pendingConnect?.takeUnless { it.isCompleted }?.completeExceptionally(error)
            failAckWaitersLocked(error)
            incomingBeforeConnect.clear()
            mutableState.value = SocketState.Disconnected
        }
        if (wasConnected) runCatching { client.send(SocketPacket(PacketType.DISCONNECT, namespace)) }
        notifyLifecycle(LifecycleEvent.Disconnected("client disconnect"))
        client.releaseEngineIfIdle()
    }

    override fun on(name: String, listener: (IncomingEvent) -> Unit): Subscription {
        require(name.isNotBlank()) { "Event name must not be blank" }
        val entry = EventListener(name, listener)
        listeners.update { it + entry }
        return object : Subscription { override fun dispose() { listeners.update { it - entry } } }
    }

    override fun onAny(listener: (IncomingEvent) -> Unit): Subscription {
        val entry = EventListener(null, listener)
        listeners.update { it + entry }
        return object : Subscription { override fun dispose() { listeners.update { it - entry } } }
    }

    override fun onAnyOutgoing(listener: (OutgoingEvent) -> Unit): Subscription {
        outgoingListeners.update { it + listener }
        return object : Subscription { override fun dispose() { outgoingListeners.update { it - listener } } }
    }

    override fun onLifecycle(listener: (LifecycleEvent) -> Unit): Subscription {
        lifecycleListeners.update { it + listener }
        return object : Subscription { override fun dispose() { lifecycleListeners.update { it - listener } } }
    }

    override fun events(name: String, bufferCapacity: Int): Flow<IncomingEvent> {
        require(bufferCapacity > 0) { "bufferCapacity must be positive" }
        return callbackFlow {
            val subscription = on(name) { event ->
                if (trySend(event).isFailure) {
                    close(SocketIoException("events(\"$name\") buffer of $bufferCapacity overflowed"))
                }
            }
            awaitClose { subscription.dispose() }
        }.buffer(bufferCapacity)
    }

    override suspend fun emit(name: String, args: List<SocketValue>): EmitResult {
        validateEventName(name)
        return sendOrBuffer(SocketPacket(PacketType.EVENT, namespace, data = eventData(name, args)))
    }

    override suspend fun emitVolatile(name: String, args: List<SocketValue>): VolatileResult {
        validateEventName(name)
        if (mutableState.value !is SocketState.Connected || !client.writable) return VolatileResult.Dropped
        val packet = SocketPacket(PacketType.EVENT, namespace, data = eventData(name, args))
        notifyOutgoing(packet)
        return try {
            client.send(packet)
            VolatileResult.AcceptedForWrite
        } catch (_: EngineWriteException) {
            VolatileResult.Dropped
        }
    }

    override suspend fun emitWithAck(name: String, args: List<SocketValue>, options: AckOptions): List<SocketValue> {
        validateEventName(name)
        require(options.maxRetries >= 0) { "maxRetries must not be negative" }
        require(options.attemptTimeout.isPositive() && options.totalTimeout.isPositive()) { "Timeouts must be positive" }
        return withTimeout(options.totalTimeout.inWholeMilliseconds.coerceAtLeast(1)) {
            // Like socket.io-client, only retried ACK emits are queued behind each other.
            if (options.maxRetries > 0) ackOrder.withLock { ackAttempts(name, args, options) }
            else ackAttempts(name, args, options)
        }
    }

    private suspend fun ackAttempts(name: String, args: List<SocketValue>, options: AckOptions): List<SocketValue> {
        var lastError: Throwable = AckTimeoutException("No acknowledgement for \"$name\"")
        repeat(options.maxRetries + 1) {
            // Stop once the total timeout cancelled this call, before writing another attempt.
            currentCoroutineContext().ensureActive()
            val waiter = CompletableDeferred<List<SocketValue>>()
            val written = CompletableDeferred<Unit>()
            val id = lock.withLock {
                val value = nextAckId
                nextAckId = if (nextAckId == Int.MAX_VALUE) 0 else nextAckId + 1
                ackWaiters[value] = AckWaiter(waiter, written)
                value
            }
            try {
                sendOrBuffer(SocketPacket(PacketType.EVENT, namespace, id, eventData(name, args)), written)
                written.await()
                val reply = withTimeoutOrNull(options.attemptTimeout.inWholeMilliseconds.coerceAtLeast(1)) {
                    waiter.await()
                }
                if (reply != null) return reply
                lastError = AckTimeoutException(
                    "No acknowledgement for \"$name\" within ${options.attemptTimeout}",
                )
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (error: TerminalAckException) {
                throw error
            } catch (error: Throwable) {
                lastError = error
            } finally {
                withContext(NonCancellable) {
                    lock.withLock {
                        ackWaiters.remove(id)
                        outgoing.removeAll { it.packet.id == id && it.packet.type == PacketType.EVENT }
                    }
                }
            }
        }
        throw lastError
    }

    private suspend fun sendOrBuffer(
        packet: SocketPacket,
        written: CompletableDeferred<Unit>? = null,
    ): EmitResult = sendOrder.withLock {
        val direct = lock.withLock {
            if (mutableState.value is SocketState.Connected && client.available && !drainingIncoming) true
            else {
                bufferLocked(OutgoingPacket(packet, written))
                false
            }
        }
        if (!direct) return@withLock EmitResult.BufferedUntilConnected
        try {
            notifyOutgoing(packet)
            client.send(packet)
            written?.complete(Unit)
            EmitResult.AcceptedForWrite
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (_: EngineWriteException) {
            // The transport failed under this write; send it again after reconnecting.
            lock.withLock { bufferLocked(OutgoingPacket(packet, written)) }
            EmitResult.BufferedUntilConnected
        }
    }

    /** Must be called while holding [lock]. */
    private fun bufferLocked(packet: OutgoingPacket) {
        if (outgoing.size >= options.maxBufferedEvents) throw BufferFullException(namespace)
        outgoing.addLast(packet)
    }

    internal suspend fun receive(packet: SocketPacket, engineGeneration: Long) {
        if (engineGeneration != client.engineGeneration) return
        when (packet.type) {
            PacketType.CONNECT -> receiveConnect(packet)
            PacketType.CONNECT_ERROR -> receiveConnectError(packet)
            PacketType.DISCONNECT -> {
                lock.withLock {
                    val error = TerminalAckException("Namespace disconnected by server")
                    desired = false
                    sentConnectGeneration = -1
                    mutableState.value = SocketState.Disconnected
                    recoveryPid = null
                    recoveryOffset = null
                    drainingIncoming = false
                    incomingBeforeConnect.clear()
                    pendingConnect?.takeUnless { it.isCompleted }?.completeExceptionally(error)
                    failAckWaitersLocked(error)
                }
                notifyLifecycle(LifecycleEvent.Disconnected("server disconnect"))
                client.releaseEngineIfIdle()
            }
            PacketType.EVENT, PacketType.BINARY_EVENT -> receiveEvent(packet, engineGeneration)
            PacketType.ACK, PacketType.BINARY_ACK -> {
                val values = (packet.data as? SocketValue.Array)?.values ?: emptyList()
                lock.withLock { packet.id?.let { ackWaiters.remove(it)?.result?.complete(values) } }
            }
        }
    }

    private suspend fun receiveConnect(packet: SocketPacket) {
        val fields = (packet.data as? SocketValue.Object)?.values ?: emptyMap()
        val id = fields["sid"].asString()
        if (id == null) {
            failNamespace(ConnectionRejectedException("Invalid namespace connection response: missing sid", packet.data))
            return
        }
        val newPid = fields["pid"].asString()
        val accepted = lock.withLock {
            if (!desired) return@withLock null
            val recovered = recoveryPid != null && recoveryPid == newPid
            if (!recovered) recoveryOffset = null
            recoveryPid = newPid
            connectionGeneration++
            val result = Connection(id, connectionGeneration, recovered)
            mutableState.value = SocketState.Connected(result)
            val pendingEvents = incomingBeforeConnect.toList()
            incomingBeforeConnect.clear()
            drainingIncoming = true
            result to pendingEvents
        }
        if (accepted == null) {
            // connect() gave up (timeout, disconnect, or failure) but the server accepted the
            // namespace: close it so the server does not keep an orphaned socket.
            runCatching { client.send(SocketPacket(PacketType.DISCONNECT, namespace)) }
            return
        }
        val (connection, replay) = accepted
        replay.forEach { (event, generation) -> receiveEvent(event, generation) }
        if (!flushOutgoing(connection)) return
        lock.withLock { pendingConnect?.takeUnless { it.isCompleted }?.complete(connection) }
        notifyLifecycle(LifecycleEvent.Connected(connection))
    }

    private suspend fun receiveConnectError(packet: SocketPacket) {
        val message = ((packet.data as? SocketValue.Object)?.values?.get("message") ?: packet.data).asString()
            ?: "Namespace connection rejected"
        val error = ConnectionRejectedException(
            message,
            (packet.data as? SocketValue.Object)?.values?.get("data"),
        )
        failNamespace(error)
    }

    private suspend fun failNamespace(error: Throwable) {
        lock.withLock {
            desired = false
            sentConnectGeneration = -1
            drainingIncoming = false
            incomingBeforeConnect.clear()
            mutableState.value = SocketState.Failed(error)
            pendingConnect?.takeUnless { it.isCompleted }?.completeExceptionally(error)
            failAckWaitersLocked(TerminalAckException("Namespace connection failed", error))
        }
        notifyLifecycle(LifecycleEvent.ConnectFailed(error))
        client.releaseEngineIfIdle()
    }

    private suspend fun receiveEvent(packet: SocketPacket, engineGeneration: Long) {
        if (mutableState.value !is SocketState.Connected) {
            val overflow = lock.withLock {
                if (!desired) return
                if (incomingBeforeConnect.size >= options.maxBufferedEvents) return@withLock true
                incomingBeforeConnect.addLast(packet to engineGeneration)
                false
            }
            // Fail only this namespace; other namespaces keep the shared transport.
            if (overflow) failNamespace(SocketIoException("Incoming event buffer is full for $namespace"))
            return
        }
        val data = (packet.data as? SocketValue.Array)?.values ?: return
        val name = data.firstOrNull().asString() ?: return
        val arguments = data.drop(1)
        // With connection state recovery the server appends an offset to events without ACK IDs.
        // Like socket.io-client, remember a trailing string but leave it in the arguments: volatile
        // events and adapters without recovery support send no offset, so it may be user data.
        if (recoveryPid != null && packet.id == null) {
            val offset = ((arguments.lastOrNull() as? SocketValue.Json)?.value as? JsonPrimitive)
                ?.takeIf { it.isString }?.content
            if (offset != null) recoveryOffset = offset
        }
        val ack = packet.id?.let { id ->
            val namespaceGeneration = connectionGeneration
            object : IncomingAck {
                private val replyLock = Mutex()
                private var replied = false
                override suspend fun reply(args: List<SocketValue>): AckReplyResult = replyLock.withLock {
                    if (replied) return AckReplyResult.AlreadyReplied
                    if (engineGeneration != client.engineGeneration ||
                        namespaceGeneration != connectionGeneration || mutableState.value !is SocketState.Connected
                    ) {
                        return AckReplyResult.ConnectionEnded
                    }
                    try {
                        client.send(SocketPacket(PacketType.ACK, namespace, id, SocketValue.Array(args)))
                    } catch (_: EngineWriteException) {
                        return AckReplyResult.ConnectionEnded
                    }
                    replied = true
                    AckReplyResult.AcceptedForWrite
                }
            }
        }
        val event = IncomingEvent(name, arguments, ack)
        listeners.value.filter { it.name == null || it.name == name }.forEach {
            runCatching { it.callback(event) }.onFailure(client::reportListenerError)
        }
    }

    /**
     * Writes events buffered while disconnected, before connect waiters are released. Returns
     * false when the connection ended or a write failed; a reconnect flushes the rest.
     */
    private suspend fun flushOutgoing(connection: Connection): Boolean {
        sendOrder.withLock {
            while (true) {
                val next = lock.withLock {
                    if (!desired || (mutableState.value as? SocketState.Connected)?.connection != connection) {
                        return false
                    }
                    if (outgoing.isEmpty()) {
                        drainingIncoming = false
                        return true
                    }
                    outgoing.removeFirst()
                }
                try {
                    notifyOutgoing(next.packet)
                    client.send(next.packet)
                    next.written?.complete(Unit)
                } catch (cancelled: CancellationException) {
                    withContext(NonCancellable) { lock.withLock { outgoing.addFirst(next) } }
                    throw cancelled
                } catch (_: EngineWriteException) {
                    lock.withLock { outgoing.addFirst(next) }
                    return false
                }
            }
        }
    }

    private fun notifyOutgoing(packet: SocketPacket) {
        if (packet.type != PacketType.EVENT && packet.type != PacketType.BINARY_EVENT) return
        val data = (packet.data as? SocketValue.Array)?.values ?: return
        val name = data.firstOrNull().asString() ?: return
        val event = OutgoingEvent(name, data.drop(1))
        outgoingListeners.value.forEach { listener ->
            runCatching { listener(event) }.onFailure(client::reportListenerError)
        }
    }

    /** Must be called while holding [lock]. */
    private fun failAckWaitersLocked(error: TerminalAckException) {
        val ids = ackWaiters.keys.toSet()
        ackWaiters.values.forEach {
            it.written.completeExceptionally(error)
            it.result.completeExceptionally(error)
        }
        ackWaiters.clear()
        outgoing.removeAll { it.packet.id in ids }
    }

    internal suspend fun transportEnded() {
        lock.withLock {
            sentConnectGeneration = -1
            drainingIncoming = false
            incomingBeforeConnect.clear()
            if (!desired) return
            if (client.options.reconnection == null) {
                mutableState.value = SocketState.Disconnected
                val error = TerminalAckException("Transport disconnected")
                pendingConnect?.takeUnless { it.isCompleted }?.completeExceptionally(error)
                failAckWaitersLocked(error)
            } else {
                mutableState.value = SocketState.Reconnecting(0)
                val error = SocketIoException("Transport disconnected")
                ackWaiters.values.filter { it.written.isCompleted }.forEach { it.result.completeExceptionally(error) }
            }
        }
        notifyLifecycle(LifecycleEvent.Disconnected("transport disconnected"))
    }

    internal fun reconnecting(attempt: Int) {
        if (!desired) return
        mutableState.value = SocketState.Reconnecting(attempt)
        notifyLifecycle(LifecycleEvent.ReconnectAttempt(attempt))
    }

    internal suspend fun reconnectFailed(error: Throwable) {
        lock.withLock {
            if (!desired) return
            desired = false
            drainingIncoming = false
            incomingBeforeConnect.clear()
            mutableState.value = SocketState.Failed(error)
            pendingConnect?.takeUnless { it.isCompleted }?.completeExceptionally(error)
            failAckWaitersLocked(TerminalAckException("Reconnection failed", error))
        }
        notifyLifecycle(LifecycleEvent.ConnectFailed(error))
    }

    internal suspend fun close() {
        lock.withLock {
            desired = false
            mutableState.value = SocketState.Closed
            drainingIncoming = false
            val error = TerminalAckException("Client closed")
            pendingConnect?.takeUnless { it.isCompleted }?.completeExceptionally(error)
            failAckWaitersLocked(error)
            outgoing.clear()
            incomingBeforeConnect.clear()
        }
    }

    private fun notifyLifecycle(event: LifecycleEvent) {
        lifecycleListeners.value.forEach { listener ->
            runCatching { listener(event) }.onFailure(client::reportListenerError)
        }
    }
}

private fun eventData(name: String, args: List<SocketValue>): SocketValue.Array =
    SocketValue.Array(listOf(SocketValue.Json(JsonPrimitive(name))) + args)

private fun validateEventName(name: String) {
    require(name.isNotBlank()) { "Event name must not be blank" }
    require(name !in setOf("connect", "connect_error", "disconnect", "disconnecting", "newListener", "removeListener")) {
        "Reserved Socket.IO event name: $name"
    }
}

private fun SocketValue?.asString(): String? = (this as? SocketValue.Json)?.value
    ?.let { it as? JsonPrimitive }?.content
