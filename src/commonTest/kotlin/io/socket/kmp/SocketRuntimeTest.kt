package io.socket.kmp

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
import kotlin.test.assertTrue
import kotlin.time.Duration.Companion.milliseconds

@OptIn(ExperimentalCoroutinesApi::class)
class SocketRuntimeTest {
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
    override val incoming: Flow<EnginePayload> = received.receiveAsFlow()
    override val writable: Boolean get() = !closed
    override suspend fun send(payload: EnginePayload) { sent.send(payload) }
    suspend fun nextText(): String = (sent.receive() as EnginePayload.Text).text
    suspend fun receive(packet: String) { received.send(EnginePayload.Text(packet)) }
    override suspend fun close() { closed = true; received.close() }
}
