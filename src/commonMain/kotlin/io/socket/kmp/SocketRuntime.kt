package io.socket.kmp

import io.ktor.client.HttpClient
import io.ktor.client.plugins.websocket.WebSockets
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.buffer
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.collect
import kotlinx.coroutines.flow.update
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.JsonPrimitive
import kotlin.math.min
import kotlin.random.Random

private class EngineWriteException(cause: Throwable? = null) :
    SocketIoException("Engine.IO transport write failed", cause)

internal class SocketIoClientImpl(
    private val endpoint: String,
    internal val scope: CoroutineScope,
    internal val options: ClientOptions,
    suppliedClient: HttpClient?,
    private val connectorOverride: (suspend (String, ClientOptions) -> EngineConnection)? = null,
) : SocketIoClient {
    private val ownsHttpClient = suppliedClient == null
    private val httpClient = suppliedClient ?: HttpClient { install(WebSockets) }
    private val connector = EngineConnector(httpClient)
    private val sockets = MutableStateFlow<Map<String, SocketImpl>>(emptyMap())
    private val openMutex = Mutex()
    private val writeMutex = Mutex()
    private var engine: EngineConnection? = null
    private var reader: Job? = null
    private var reconnectJob: Job? = null
    private var closed = false
    internal var engineGeneration: Long = 0
        private set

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
            check(!closed) { "Socket.IO client is closed" }
            if (engine != null) return
            val connected = connectorOverride?.invoke(endpoint, options) ?: connector.connect(endpoint, options)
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
        writeMutex.withLock {
            val current = engine ?: throw EngineWriteException()
            try {
                for (payload in payloads) current.send(payload)
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (error: Throwable) {
                closeAfterWriteFailure(current)
                throw EngineWriteException(error)
            }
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
        val policy = options.reconnection ?: return
        if (sockets.value.values.none { it.wantsConnection }) return
        if (reconnectJob?.isActive == true) return
        reconnectJob = scope.launch { reconnect(policy) }
    }

    private suspend fun reconnect(policy: ReconnectionPolicy) {
        var attempt = 0
        var waitMs = policy.initialDelay.inWholeMilliseconds.coerceAtLeast(0)
        while (!closed && sockets.value.values.any { it.wantsConnection }) {
            attempt++
            if (policy.maxAttempts != null && attempt > policy.maxAttempts) {
                val error = SocketIoException("Reconnection exhausted after ${policy.maxAttempts} attempts")
                sockets.value.values.forEach { it.reconnectFailed(error) }
                return
            }
            sockets.value.values.forEach { it.reconnecting(attempt) }
            val spread = (waitMs * policy.jitter.coerceIn(0.0, 1.0)).toLong()
            delay((waitMs + Random.nextLong(-spread, spread + 1)).coerceAtLeast(0))
            if (closed || sockets.value.values.none { it.wantsConnection }) return
            try {
                ensureEngine()
                sockets.value.values.filter { it.wantsConnection }.forEach { it.sendConnect() }
                return
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (_: Throwable) {
                waitMs = min((waitMs * 2).coerceAtLeast(1), policy.maxDelay.inWholeMilliseconds.coerceAtLeast(1))
            }
        }
    }

    internal fun reconnectAfterOpenFailure() {
        val policy = options.reconnection ?: return
        if (reconnectJob?.isActive == true) return
        reconnectJob = scope.launch { reconnect(policy) }
    }

    override suspend fun close() {
        openMutex.withLock {
            if (closed) return
            closed = true
            reconnectJob?.cancel()
            sockets.value.values.forEach { it.close() }
            val current = engine
            engine = null
            reader?.cancel()
            current?.close()
            if (ownsHttpClient) httpClient.close()
        }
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
    private val lock = Mutex()
    private val ackOrder = Mutex()
    private val outgoing = ArrayDeque<OutgoingPacket>()
    private val incomingBeforeConnect = ArrayDeque<Pair<SocketPacket, Long>>()
    private val ackWaiters = mutableMapOf<Int, AckWaiter>()
    private var nextAckId = 0
    private var pendingConnect: CompletableDeferred<Connection>? = null
    private var desired = false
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
        try {
            client.ensureEngine()
            sendConnect()
        } catch (cancelled: CancellationException) {
            throw cancelled
        } catch (error: Throwable) {
            if (client.options.reconnection == null) {
                lock.withLock {
                    if (pendingConnect === pending && !pending.isCompleted) {
                        desired = false
                        mutableState.value = SocketState.Failed(error)
                        pending.completeExceptionally(error)
                    }
                }
                notifyLifecycle(LifecycleEvent.ConnectFailed(error))
            } else {
                client.reconnectAfterOpenFailure()
            }
        }
        return try {
            withTimeout(client.options.connectTimeout.inWholeMilliseconds.coerceAtLeast(1)) { pending.await() }
        } catch (error: kotlinx.coroutines.TimeoutCancellationException) {
            lock.withLock {
                if (pendingConnect === pending && !pending.isCompleted) {
                    desired = false
                    sentConnectGeneration = -1
                    mutableState.value = SocketState.Failed(error)
                    pending.completeExceptionally(error)
                }
            }
            notifyLifecycle(LifecycleEvent.ConnectFailed(error))
            client.releaseEngineIfIdle()
            throw error
        }
    }

    internal suspend fun sendConnect() {
        lock.withLock {
            if (!desired || sentConnectGeneration == client.engineGeneration) return
            val auth = options.auth?.invoke()?.mapValues { SocketValue.Json(it.value) } ?: emptyMap()
            val data = auth.toMutableMap<String, SocketValue>()
            recoveryPid?.let { pid ->
                val offset = recoveryOffset
                if (offset != null) {
                    data["pid"] = SocketValue.Json(JsonPrimitive(pid))
                    data["offset"] = SocketValue.Json(JsonPrimitive(offset))
                }
            }
            client.send(SocketPacket(PacketType.CONNECT, namespace, data = SocketValue.Object(data)))
            sentConnectGeneration = client.engineGeneration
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

    override fun events(name: String, bufferCapacity: Int) = callbackFlow {
        require(bufferCapacity >= 0) { "bufferCapacity must not be negative" }
        val subscription = on(name) { trySend(it) }
        awaitClose { subscription.dispose() }
    }.buffer(bufferCapacity)

    override suspend fun emit(name: String, args: List<SocketValue>): EmitResult {
        validateEventName(name)
        return sendOrBuffer(SocketPacket(PacketType.EVENT, namespace, data = eventData(name, args)))
    }

    override suspend fun emitVolatile(name: String, args: List<SocketValue>): VolatileResult {
        validateEventName(name)
        if (mutableState.value !is SocketState.Connected || !client.writable) return VolatileResult.Dropped
        val packet = SocketPacket(PacketType.EVENT, namespace, data = eventData(name, args))
        notifyOutgoing(packet)
        client.send(packet)
        return VolatileResult.AcceptedForWrite
    }

    override suspend fun emitWithAck(name: String, args: List<SocketValue>, options: AckOptions): List<SocketValue> {
        validateEventName(name)
        require(options.maxRetries >= 0)
        require(options.attemptTimeout.isPositive() && options.totalTimeout.isPositive())
        return withTimeout(options.totalTimeout.inWholeMilliseconds.coerceAtLeast(1)) {
            ackOrder.withLock {
                var lastError: Throwable = SocketIoException("Acknowledgement timed out")
                repeat(options.maxRetries + 1) {
                    val waiter = CompletableDeferred<List<SocketValue>>()
                    val written = CompletableDeferred<Unit>()
                    val id = lock.withLock {
                        val value = nextAckId++
                        ackWaiters[value] = AckWaiter(waiter, written)
                        value
                    }
                    try {
                        sendOrBuffer(SocketPacket(PacketType.EVENT, namespace, id, eventData(name, args)), written)
                        written.await()
                        return@withLock withTimeout(options.attemptTimeout.inWholeMilliseconds.coerceAtLeast(1)) {
                            waiter.await()
                        }
                    } catch (cancelled: CancellationException) {
                        lastError = cancelled
                        if (cancelled !is kotlinx.coroutines.TimeoutCancellationException) throw cancelled
                    } catch (error: TerminalAckException) {
                        throw error
                    } catch (error: Throwable) {
                        lastError = error
                    } finally {
                        lock.withLock {
                            ackWaiters.remove(id)
                            outgoing.removeAll { it.packet.id == id && it.packet.type == PacketType.EVENT }
                        }
                    }
                }
                throw lastError
            }
        }
    }

    private suspend fun sendOrBuffer(
        packet: SocketPacket,
        written: CompletableDeferred<Unit>? = null,
    ): EmitResult = lock.withLock {
        if (mutableState.value is SocketState.Connected && client.available && !drainingIncoming) {
            try {
                notifyOutgoing(packet)
                client.send(packet)
                written?.complete(Unit)
                return@withLock EmitResult.AcceptedForWrite
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (error: EngineWriteException) {
                if (written == null) throw (error.cause ?: error)
                // The Engine reader may not have published the transport failure yet. Keep this
                // attempt queued so its timeout starts only after a reconnect writes it.
            }
        }
        if (outgoing.size >= options.maxBufferedEvents) throw BufferFullException(namespace)
        outgoing.addLast(OutgoingPacket(packet, written))
        EmitResult.BufferedUntilConnected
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
            failNamespaceConnect(ConnectionRejectedException("Invalid namespace connection response: missing sid", packet.data))
            return
        }
        val newPid = fields["pid"].asString()
        val recovered = recoveryPid != null && recoveryPid == newPid
        val (connection, replay) = lock.withLock {
            if (!desired) return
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
        replay.forEach { (event, generation) -> receiveEvent(event, generation) }
        lock.withLock {
            if (!desired || (mutableState.value as? SocketState.Connected)?.connection != connection) return
            drainingIncoming = false
            flushOutgoingLocked()
        }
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
        failNamespaceConnect(error)
    }

    private suspend fun failNamespaceConnect(error: ConnectionRejectedException) {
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
            lock.withLock {
                if (!desired) return
                if (incomingBeforeConnect.size >= options.maxBufferedEvents) {
                    throw SocketIoException("Incoming event buffer is full for $namespace")
                }
                incomingBeforeConnect.addLast(packet to engineGeneration)
            }
            return
        }
        val data = (packet.data as? SocketValue.Array)?.values ?: return
        val name = data.firstOrNull().asString() ?: return
        var arguments = data.drop(1)
        // The recovery adapter appends offsets only to events without ACK IDs.
        // ACK callbacks cannot be persisted and replayed by the server.
        if (recoveryPid != null && packet.id == null && arguments.isNotEmpty()) {
            val offset = arguments.last().asString()
            if (offset != null) {
                recoveryOffset = offset
                arguments = arguments.dropLast(1)
            }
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
                    client.send(SocketPacket(PacketType.ACK, namespace, id, SocketValue.Array(args)))
                    replied = true
                    AckReplyResult.AcceptedForWrite
                }
            }
        }
        val event = IncomingEvent(name, arguments, ack)
        listeners.value.filter { it.name == null || it.name == name }.forEach { runCatching { it.callback(event) } }
    }

    /** Must be called while holding [lock], before connect waiters or listeners are released. */
    private suspend fun flushOutgoingLocked() {
        while (mutableState.value is SocketState.Connected && outgoing.isNotEmpty()) {
            val outgoingPacket = outgoing.removeFirst()
            try {
                notifyOutgoing(outgoingPacket.packet)
                client.send(outgoingPacket.packet)
                outgoingPacket.written?.complete(Unit)
            } catch (error: Throwable) {
                outgoing.addFirst(outgoingPacket)
                throw error
            }
        }
    }

    private fun notifyOutgoing(packet: SocketPacket) {
        if (packet.type != PacketType.EVENT && packet.type != PacketType.BINARY_EVENT) return
        val data = (packet.data as? SocketValue.Array)?.values ?: return
        val name = data.firstOrNull().asString() ?: return
        val event = OutgoingEvent(name, data.drop(1))
        outgoingListeners.value.forEach { runCatching { it(event) } }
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
        lifecycleListeners.value.forEach { runCatching { it(event) } }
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
