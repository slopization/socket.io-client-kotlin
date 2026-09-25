package io.socket.kmp

import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.JsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds

@OptIn(ExperimentalCoroutinesApi::class)
class SocketRuntimeTest {
    @Test
    fun outgoingCatchAllObservesWrittenEventsButNotDroppedVolatileOrAckReplies() = runTest {
        val engine = FakeEngine()
        val client = SocketIoClientImpl("https://example.test", backgroundScope, ClientOptions(), null) { _, _ -> engine }
        val socket = client.socket()
        val observed = mutableListOf<OutgoingEvent>()
        val subscription = socket.onAnyOutgoing { observed += it }

        assertEquals(EmitResult.BufferedUntilConnected, socket.emit("queued", listOf(text("one"))))
        assertTrue(observed.isEmpty())
        val connecting = async { socket.connect() }
        runCurrent()
        assertEquals("0{}", engine.nextText())
        engine.receive("0{\"sid\":\"id\"}")
        runCurrent()
        connecting.await()
        assertEquals("2[\"queued\",\"one\"]", engine.nextText())
        assertEquals(listOf(OutgoingEvent("queued", listOf(text("one")))), observed)

        engine.reportWritable(false)
        assertEquals(VolatileResult.Dropped, socket.emitVolatile("dropped"))
        assertEquals(1, observed.size)
        engine.reportWritable(true)
        assertEquals(VolatileResult.AcceptedForWrite, socket.emitVolatile("sent"))
        assertEquals("2[\"sent\"]", engine.nextText())

        var incomingAck: IncomingAck? = null
        socket.on("question") { incomingAck = it.ack }
        engine.receive("27[\"question\"]")
        runCurrent()
        assertEquals(AckReplyResult.AcceptedForWrite, incomingAck!!.reply())
        assertEquals("37[]", engine.nextText())
        assertEquals(listOf("queued", "sent"), observed.map { it.name })

        subscription.dispose()
        socket.emit("after")
        assertEquals("2[\"after\"]", engine.nextText())
        assertEquals(listOf("queued", "sent"), observed.map { it.name })
        client.close()
    }

    @Test
    fun initialEngineFailureReconnectsBeforeCompletingConnect() = runTest {
        val engine = FakeEngine()
        var openAttempts = 0
        val client = SocketIoClientImpl(
            "https://example.test",
            backgroundScope,
            ClientOptions(
                connectTimeout = 1_000.milliseconds,
                reconnection = ReconnectionPolicy(
                    maxAttempts = 1,
                    initialDelay = 10.milliseconds,
                    maxDelay = 10.milliseconds,
                    jitter = 0.0,
                ),
            ),
            null,
        ) { _, _ ->
            openAttempts++
            if (openAttempts == 1) throw SocketIoException("engine unavailable")
            engine
        }
        val socket = client.socket()
        val lifecycle = mutableListOf<LifecycleEvent>()
        socket.onLifecycle { lifecycle += it }

        val connecting = async { socket.connect() }
        runCurrent()
        assertEquals(SocketState.Reconnecting(1), socket.state.value)
        assertEquals(1, assertIs<LifecycleEvent.ReconnectAttempt>(lifecycle.single()).attempt)

        advanceTimeBy(10)
        runCurrent()
        assertEquals("0{}", engine.nextText())
        engine.receive("0{\"sid\":\"reconnected\"}")
        runCurrent()

        assertEquals("reconnected", connecting.await().id)
        assertEquals(2, openAttempts)
        assertIs<LifecycleEvent.Connected>(lifecycle.last())
        client.close()
    }

    @Test
    fun initialEngineFailureReportsExhaustedReconnectPolicy() = runTest {
        var openAttempts = 0
        val client = SocketIoClientImpl(
            "https://example.test",
            backgroundScope,
            ClientOptions(
                connectTimeout = 1_000.milliseconds,
                reconnection = ReconnectionPolicy(
                    maxAttempts = 2,
                    initialDelay = 1.milliseconds,
                    maxDelay = 1.milliseconds,
                    jitter = 0.0,
                ),
            ),
            null,
        ) { _, _ ->
            openAttempts++
            throw SocketIoException("engine unavailable")
        }
        val socket = client.socket()
        val lifecycle = mutableListOf<LifecycleEvent>()
        socket.onLifecycle { lifecycle += it }
        val connecting = async { runCatching { socket.connect() } }

        runCurrent()
        advanceTimeBy(1)
        runCurrent()
        advanceTimeBy(1)
        runCurrent()

        val error = assertIs<SocketIoException>(connecting.await().exceptionOrNull())
        assertTrue(error.message.orEmpty().contains("exhausted"))
        assertEquals(3, openAttempts)
        assertIs<SocketState.Failed>(socket.state.value)
        assertEquals(listOf(1, 2), lifecycle.filterIsInstance<LifecycleEvent.ReconnectAttempt>().map { it.attempt })
        assertIs<LifecycleEvent.ConnectFailed>(lifecycle.last())
        client.close()
    }

    @Test
    fun bufferedEmitIsWrittenAfterNamespaceConnect() = runTest {
        val engine = FakeEngine()
        val client = SocketIoClientImpl("https://example.test", backgroundScope, ClientOptions(), null) { _, _ -> engine }
        val socket = client.socket()
        assertEquals(EmitResult.BufferedUntilConnected, socket.emit("hello", listOf(text("world"))))

        val connecting = async { socket.connect() }
        runCurrent()
        assertEquals("0{}", engine.nextText())
        engine.receive("0{\"sid\":\"namespace-id\"}")
        runCurrent()

        assertEquals("namespace-id", connecting.await().id)
        assertEquals("2[\"hello\",\"world\"]", engine.nextText())
        assertIs<SocketState.Connected>(socket.state.value)
        client.close()
    }

    @Test
    fun incomingAckIsSingleUseAndOutgoingAckCompletes() = runTest {
        val engine = FakeEngine()
        val client = SocketIoClientImpl("https://example.test", backgroundScope, ClientOptions(), null) { _, _ -> engine }
        val socket = client.socket()
        val connecting = async { socket.connect() }
        runCurrent()
        engine.nextText()
        engine.receive("0{\"sid\":\"id\"}")
        runCurrent()
        connecting.await()

        var incoming: IncomingEvent? = null
        socket.on("question") { incoming = it }
        engine.receive("27[\"question\",1]")
        runCurrent()
        val ack = incoming!!.ack!!
        assertEquals(AckReplyResult.AcceptedForWrite, ack.reply(listOf(text("yes"))))
        assertEquals("37[\"yes\"]", engine.nextText())
        assertEquals(AckReplyResult.AlreadyReplied, ack.reply())

        val outgoing = async { socket.emitWithAck("ask", listOf(text("value"))) }
        runCurrent()
        assertEquals("20[\"ask\",\"value\"]", engine.nextText())
        engine.receive("30[\"answer\"]")
        runCurrent()
        assertEquals(listOf(text("answer")), outgoing.await())
        client.close()
    }

    @Test
    fun recoveryUsesPidAndLastOffsetOnReconnect() = runTest {
        val first = FakeEngine()
        val second = FakeEngine()
        val engines = Channel<FakeEngine>(Channel.UNLIMITED)
        engines.send(first)
        engines.send(second)
        val client = SocketIoClientImpl(
            "https://example.test", backgroundScope,
            ClientOptions(reconnection = ReconnectionPolicy(initialDelay = 1.milliseconds, maxDelay = 1.milliseconds, jitter = 0.0)),
            null,
        ) { _, _ -> engines.receive() }
        val socket = client.socket()
        val missed = mutableListOf<IncomingEvent>()
        socket.on("missed") { missed += it }
        val initial = async { socket.connect() }
        runCurrent()
        first.nextText()
        first.receive("0{\"sid\":\"id-1\",\"pid\":\"private-id\"}")
        runCurrent()
        assertFalse(initial.await().recovered)
        first.receive("2[\"update\",42,\"offset-7\"]")
        runCurrent()
        val acknowledgedEvents = mutableListOf<IncomingEvent>()
        socket.on("needsAck") { acknowledgedEvents += it }
        first.receive("27[\"needsAck\",\"question\"]")
        runCurrent()
        assertEquals(listOf(SocketValue.Json(JsonPrimitive("question"))), acknowledgedEvents.single().args)
        assertTrue(acknowledgedEvents.single().ack != null)
        first.close()
        runCurrent()
        advanceTimeBy(1)
        runCurrent()
        assertEquals("0{\"pid\":\"private-id\",\"offset\":\"offset-7\"}", second.nextText())
        // socket.io/test/connection-state-recovery.ts replays EVENT packets before CONNECT.
        second.receive("2[\"missed\",42,\"offset-8\"]")
        runCurrent()
        assertTrue(missed.isEmpty())
        second.receive("0{\"sid\":\"id-2\",\"pid\":\"private-id\"}")
        runCurrent()
        assertTrue((socket.state.value as SocketState.Connected).connection.recovered)
        assertEquals(listOf(SocketValue.Json(JsonPrimitive(42))), missed.single().args)
        client.close()
    }

    @Test
    fun recoveredEventsAreDeliveredBeforeBufferedOutgoingPackets() = runTest {
        val engine = FakeEngine()
        val client = SocketIoClientImpl("https://example.test", backgroundScope, ClientOptions(), null) { _, _ -> engine }
        val socket = client.socket()
        var outboundObservedDuringReplay: String? = null
        val received = mutableListOf<IncomingEvent>()
        socket.on("missed") {
            outboundObservedDuringReplay = engine.tryNextText()
            received += it
        }
        assertEquals(EmitResult.BufferedUntilConnected, socket.emit("queued"))

        val connecting = async { socket.connect() }
        runCurrent()
        assertEquals("0{}", engine.nextText())
        engine.receive("2[\"missed\",42,\"offset-1\"]")
        runCurrent()
        engine.receive("0{\"sid\":\"id\",\"pid\":\"private-id\"}")
        runCurrent()

        connecting.await()
        assertNull(outboundObservedDuringReplay)
        assertEquals(listOf(SocketValue.Json(JsonPrimitive(42))), received.single().args)
        assertEquals("2[\"queued\"]", engine.nextText())
        client.close()
    }

    @Test
    fun timedOutAckRetriesAndIgnoresTheLateFirstReply() = runTest {
        // socket.io-client/test/socket.ts: timeout and acknowledgement retry cases.
        val engine = FakeEngine()
        val client = SocketIoClientImpl("https://example.test", backgroundScope, ClientOptions(), null) { _, _ -> engine }
        val socket = client.socket()
        val connecting = async { socket.connect() }
        runCurrent()
        engine.nextText()
        engine.receive("0{\"sid\":\"id\"}")
        runCurrent()
        connecting.await()

        val outgoing = mutableListOf<OutgoingEvent>()
        socket.onAnyOutgoing { outgoing += it }
        val reply = async {
            socket.emitWithAck(
                "ask",
                options = AckOptions(attemptTimeout = 100.milliseconds, totalTimeout = 500.milliseconds, maxRetries = 1),
            )
        }
        runCurrent()
        assertEquals("20[\"ask\"]", engine.nextText())
        advanceTimeBy(100)
        runCurrent()
        assertEquals("21[\"ask\"]", engine.nextText())
        engine.receive("30[\"late\"]")
        engine.receive("31[\"ok\"]")
        runCurrent()
        assertEquals(listOf(text("ok")), reply.await())
        assertEquals(listOf(OutgoingEvent("ask", emptyList()), OutgoingEvent("ask", emptyList())), outgoing)
        client.close()
    }

    @Test
    fun ackRetryWaitsForReconnectAndKeepsLaterAckEmitsOrdered() = runTest {
        val first = FakeEngine()
        val second = FakeEngine()
        val engines = Channel<FakeEngine>(Channel.UNLIMITED)
        engines.send(first)
        engines.send(second)
        val client = SocketIoClientImpl(
            "https://example.test",
            backgroundScope,
            ClientOptions(
                reconnection = ReconnectionPolicy(
                    initialDelay = 1_000.milliseconds,
                    maxDelay = 1_000.milliseconds,
                    jitter = 0.0,
                ),
            ),
            null,
        ) { _, _ -> engines.receive() }
        val socket = client.socket()
        val connecting = async { socket.connect() }
        runCurrent()
        first.nextText()
        first.receive("0{\"sid\":\"first\"}")
        runCurrent()
        connecting.await()

        val ackOptions = AckOptions(
            attemptTimeout = 100.milliseconds,
            totalTimeout = 3_000.milliseconds,
            maxRetries = 1,
        )
        val firstReply = async { socket.emitWithAck("first", options = ackOptions) }
        val secondReply = async { socket.emitWithAck("second", options = ackOptions) }
        runCurrent()
        assertEquals("20[\"first\"]", first.nextText())

        first.close()
        runCurrent()
        advanceTimeBy(500)
        runCurrent()
        assertTrue(firstReply.isActive)
        assertTrue(secondReply.isActive)
        assertNull(second.tryNextText())

        advanceTimeBy(500)
        runCurrent()
        assertEquals("0{}", second.nextText())
        second.receive("0{\"sid\":\"second\"}")
        runCurrent()
        assertEquals("21[\"first\"]", second.nextText())
        assertNull(second.tryNextText())

        second.receive("31[\"first-ok\"]")
        runCurrent()
        assertEquals(listOf(text("first-ok")), firstReply.await())
        assertEquals("22[\"second\"]", second.nextText())
        second.receive("32[\"second-ok\"]")
        runCurrent()
        assertEquals(listOf(text("second-ok")), secondReply.await())
        client.close()
    }

    @Test
    fun ackWriteFailureWaitsForReconnectWithoutConsumingRetry() = runTest {
        val first = FakeEngine()
        val second = FakeEngine()
        val engines = Channel<FakeEngine>(Channel.UNLIMITED)
        engines.send(first)
        engines.send(second)
        val client = SocketIoClientImpl(
            "https://example.test",
            backgroundScope,
            ClientOptions(
                reconnection = ReconnectionPolicy(
                    initialDelay = 1.milliseconds,
                    maxDelay = 1.milliseconds,
                    jitter = 0.0,
                ),
            ),
            null,
        ) { _, _ -> engines.receive() }
        val socket = client.socket()
        val connecting = async { socket.connect() }
        runCurrent()
        first.nextText()
        first.receive("0{\"sid\":\"first\"}")
        runCurrent()
        connecting.await()

        first.failNextWrite()
        val reply = async(start = CoroutineStart.UNDISPATCHED) {
            socket.emitWithAck(
                "ask",
                options = AckOptions(attemptTimeout = 100.milliseconds, totalTimeout = 1_000.milliseconds, maxRetries = 0),
            )
        }
        assertTrue(reply.isActive)

        runCurrent()
        advanceTimeBy(1)
        runCurrent()
        assertEquals("0{}", second.nextText())
        second.receive("0{\"sid\":\"second\"}")
        runCurrent()

        assertEquals("20[\"ask\"]", second.nextText())
        second.receive("30[\"ok\"]")
        runCurrent()
        assertEquals(listOf(text("ok")), reply.await())
        client.close()
    }

    @Test
    fun serverDisconnectFailsPendingAckWithoutRetrying() = runTest {
        val engine = FakeEngine()
        val client = SocketIoClientImpl("https://example.test", backgroundScope, ClientOptions(), null) { _, _ -> engine }
        val socket = client.socket()
        val connecting = async { socket.connect() }
        runCurrent()
        engine.nextText()
        engine.receive("0{\"sid\":\"id\"}")
        runCurrent()
        connecting.await()

        val reply = async {
            runCatching {
                socket.emitWithAck(
                    "ask",
                    options = AckOptions(attemptTimeout = 100.milliseconds, totalTimeout = 1_000.milliseconds, maxRetries = 2),
                )
            }
        }
        runCurrent()
        assertEquals("20[\"ask\"]", engine.nextText())
        engine.receive("1")
        runCurrent()

        assertIs<SocketIoException>(reply.await().exceptionOrNull())
        assertEquals(SocketState.Disconnected, socket.state.value)
        advanceTimeBy(300)
        runCurrent()
        assertNull(engine.tryNextText())
        client.close()
    }

    @Test
    fun disconnectFailsAckBufferedBeforeConnect() = runTest {
        val engine = FakeEngine()
        val client = SocketIoClientImpl("https://example.test", backgroundScope, ClientOptions(), null) { _, _ -> engine }
        val socket = client.socket()
        val reply = async {
            runCatching {
                socket.emitWithAck(
                    "ask",
                    options = AckOptions(attemptTimeout = 100.milliseconds, totalTimeout = 1_000.milliseconds, maxRetries = 2),
                )
            }
        }
        runCurrent()
        assertTrue(reply.isActive)

        socket.disconnect()
        runCurrent()

        assertIs<SocketIoException>(reply.await().exceptionOrNull())
        assertNull(engine.tryNextText())
        client.close()
    }

    @Test
    fun connectPacketWithoutSidFailsImmediately() = runTest {
        val engine = FakeEngine()
        val client = SocketIoClientImpl("https://example.test", backgroundScope, ClientOptions(), null) { _, _ -> engine }
        val socket = client.socket()
        val lifecycle = mutableListOf<LifecycleEvent>()
        socket.onLifecycle { lifecycle += it }
        val connecting = async { runCatching { socket.connect() } }
        runCurrent()
        engine.nextText()

        engine.receive("0{}")
        runCurrent()

        assertIs<ConnectionRejectedException>(connecting.await().exceptionOrNull())
        val failed = assertIs<SocketState.Failed>(socket.state.value)
        assertIs<ConnectionRejectedException>(failed.error)
        assertIs<LifecycleEvent.ConnectFailed>(lifecycle.single())
        client.close()
    }

    @Test
    fun runtimeDecoderHonorsConfiguredBinaryAttachmentLimit() = runTest {
        val engine = FakeEngine()
        val client = SocketIoClientImpl(
            "https://example.test",
            backgroundScope,
            ClientOptions(maxBinaryAttachments = 11),
            null,
        ) { _, _ -> engine }
        val socket = client.socket()
        val connecting = async { socket.connect() }
        runCurrent()
        engine.nextText()
        engine.receive("0{\"sid\":\"id\"}")
        runCurrent()
        connecting.await()

        val received = mutableListOf<IncomingEvent>()
        socket.on("binary") { received += it }
        val binaries = List(11) { SocketValue.Binary(byteArrayOf(it.toByte())) }
        val packet = SocketPacket(
            PacketType.BINARY_EVENT,
            "/",
            data = SocketValue.Array(listOf(text("binary")) + binaries),
        )
        SocketIoCodec.encode(packet).forEach { engine.receive(it) }
        runCurrent()

        assertEquals(binaries, received.single().args)
        client.close()
    }

    @Test
    fun ordinaryEmitDoesNotRemainBufferedForTransientUnwritableState() = runTest {
        val engine = FakeEngine()
        val client = SocketIoClientImpl("https://example.test", backgroundScope, ClientOptions(), null) { _, _ -> engine }
        val socket = client.socket()
        val connecting = async { socket.connect() }
        runCurrent()
        engine.nextText()
        engine.receive("0{\"sid\":\"id\"}")
        runCurrent()
        connecting.await()

        engine.reportWritable(false)
        assertEquals(EmitResult.AcceptedForWrite, socket.emit("ordinary"))
        assertEquals("2[\"ordinary\"]", engine.nextText())
        client.close()
    }

    @Test
    fun volatileEventDropsWhenDisconnected() = runTest {
        // socket.io-client/test/socket.ts: volatile packets before connection.
        val engine = FakeEngine()
        val client = SocketIoClientImpl("https://example.test", backgroundScope, ClientOptions(), null) { _, _ -> engine }
        val socket = client.socket()
        assertEquals(VolatileResult.Dropped, socket.emitVolatile("sample"))
        assertEquals(EmitResult.BufferedUntilConnected, socket.emit("sample"))
        val connecting = async { socket.connect() }
        runCurrent()
        engine.nextText()
        engine.receive("0{\"sid\":\"id\"}")
        runCurrent()
        connecting.await()
        assertEquals("2[\"sample\"]", engine.nextText())
        assertEquals(VolatileResult.AcceptedForWrite, socket.emitVolatile("sample"))
        assertEquals("2[\"sample\"]", engine.nextText())
        client.close()
    }

    @Test
    fun malformedPacketClosesTheTransport() = runTest {
        // socket.io-client/test/connection.ts: close the engine upon decoding exception.
        val engine = FakeEngine()
        val client = SocketIoClientImpl(
            "https://example.test", backgroundScope, ClientOptions(reconnection = null), null,
        ) { _, _ -> engine }
        val socket = client.socket()
        val connecting = async { socket.connect() }
        runCurrent()
        engine.nextText()
        engine.receive("0{\"sid\":\"id\"}")
        runCurrent()
        connecting.await()

        engine.receive("9")
        runCurrent()
        assertEquals(SocketState.Disconnected, socket.state.value)
        assertFalse(engine.writable)
        client.close()
    }
}

private fun text(value: String) = SocketValue.Json(JsonPrimitive(value))

private class FakeEngine : EngineConnection {
    private val received = Channel<EnginePayload>(Channel.UNLIMITED)
    private val sent = Channel<EnginePayload>(Channel.UNLIMITED)
    private var closed = false
    private var failNextWrite = false
    private var reportedWritable = true
    override val incoming: Flow<EnginePayload> = received.receiveAsFlow()
    override val writable: Boolean get() = !closed && reportedWritable
    override suspend fun send(payload: EnginePayload) {
        if (failNextWrite) {
            failNextWrite = false
            throw SocketIoException("Engine write failed")
        }
        if (closed) throw SocketIoException("Engine is closed")
        sent.send(payload)
    }
    suspend fun nextText(): String = (sent.receive() as EnginePayload.Text).text
    fun tryNextText(): String? = (sent.tryReceive().getOrNull() as? EnginePayload.Text)?.text
    suspend fun receive(packet: String) { received.send(EnginePayload.Text(packet)) }
    suspend fun receive(payload: EnginePayload) { received.send(payload) }
    fun failNextWrite() { failNextWrite = true }
    fun reportWritable(value: Boolean) { reportedWritable = value }
    override suspend fun close() { closed = true; received.close() }
}
