package io.socket.kmp

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.client.plugins.HttpSend
import io.ktor.client.plugins.plugin
import io.ktor.client.plugins.websocket.WebSockets
import io.ktor.http.HttpMethod
import io.ktor.http.HttpStatusCode
import io.ktor.http.content.TextContent
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNull
import kotlin.test.assertTrue

/** Engine.IO v4 polling behavior from engine.io-client/lib/socket.ts and transports/polling.ts. */
class EngineSessionTest {
    /** A scripted Engine.IO server: each long-poll GET answers with the next body sent to [polls]. */
    private class ScriptedServer(
        open: String = OPEN,
        handshakeStatus: HttpStatusCode = HttpStatusCode.OK,
    ) {
        val polls = Channel<String>(Channel.UNLIMITED)
        val posts = Channel<String>(Channel.UNLIMITED)
        var pollRequests = 0
            private set

        /** Completed when a WebSocket probe starts; the probe then fails once [failProbe] completes. */
        val probeStarted = CompletableDeferred<Unit>()
        val failProbe = CompletableDeferred<Unit>()

        val client = HttpClient(MockEngine { request ->
            when {
                request.method == HttpMethod.Get && request.url.parameters["sid"] == null ->
                    respond(open, handshakeStatus)
                request.method == HttpMethod.Get -> {
                    pollRequests++
                    respond(polls.receive())
                }
                else -> {
                    posts.send((request.body as TextContent).text)
                    respond("ok")
                }
            }
        }) {
            install(WebSockets)
        }.also { client ->
            // MockEngine cannot open WebSockets; hold the probe open to control the upgrade's timing.
            client.plugin(HttpSend).intercept { request ->
                if (request.url.protocol.name == "ws" || request.url.protocol.name == "wss") {
                    probeStarted.complete(Unit)
                    failProbe.await()
                    throw IllegalStateException("WebSocket probe refused")
                }
                execute(request)
            }
        }

        suspend fun connect(): EngineConnection = EngineConnector(client).connect(
            "http://example.test",
            ClientOptions(transports = listOf(Transport.Polling, Transport.WebSocket)),
        )
    }

    /** Collects a connection's incoming payloads, and how its stream ended. */
    private class Received(scope: CoroutineScope, connection: EngineConnection) {
        val payloads = Channel<EnginePayload>(Channel.UNLIMITED)
        val ended = CompletableDeferred<Throwable?>()

        init {
            scope.launch {
                ended.complete(runCatching { connection.incoming.collect { payloads.send(it) } }.exceptionOrNull())
            }
        }

        suspend fun nextText(): String = assertIs<EnginePayload.Text>(payloads.receive()).text
    }

    /** The session runs on real threads, so keep its timeouts out of virtual time. */
    private fun realTime(block: suspend CoroutineScope.() -> Unit) = runTest {
        withContext(Dispatchers.Default) { withTimeout(10_000) { block() } }
    }

    @Test
    fun pollingDeliversTextAndBase64BinaryMessages() = realTime {
        val server = ScriptedServer()
        val connection = server.connect()
        val received = Received(this, connection)

        server.polls.send("4hello\u001ebAQL/\u001e6")
        assertEquals("hello", received.nextText())
        assertContentEquals(byteArrayOf(1, 2, -1), assertIs<EnginePayload.Binary>(received.payloads.receive()).bytes)

        connection.close()
        server.client.close()
    }

    @Test
    fun pingIsAnsweredWithPong() = realTime {
        val server = ScriptedServer()
        val connection = server.connect()
        Received(this, connection)

        server.polls.send("2")
        assertEquals("3", server.posts.receive())

        connection.close()
        server.client.close()
    }

    @Test
    fun missingPingEndsTheConnection() = realTime {
        val server = ScriptedServer(open = OPEN.replace("60000", "50"))
        val connection = server.connect()
        val received = Received(this, connection)

        val failure = received.ended.await()
        assertTrue(failure?.message.orEmpty().contains("ping timeout"), "unexpected end: $failure")
        assertTrue(!connection.writable)
        server.client.close()
    }

    @Test
    fun pingsKeepTheConnectionAlive() = realTime {
        val server = ScriptedServer(open = OPEN.replace("60000", "100"))
        val connection = server.connect()
        val received = Received(this, connection)

        // Each ping restarts the pingInterval + pingTimeout (200 ms) deadline.
        repeat(5) {
            delay(80)
            server.polls.send("2")
            assertEquals("3", server.posts.receive())
        }
        assertTrue(!received.ended.isCompleted)
        connection.close()
        server.client.close()
    }

    @Test
    fun serverClosePacketEndsTheConnection() = realTime {
        val server = ScriptedServer()
        val connection = server.connect()
        val received = Received(this, connection)

        server.polls.send("1")
        assertTrue(received.ended.await()?.message.orEmpty().contains("closed session"))
        assertFailsWith<IllegalStateException> { connection.send(EnginePayload.Text("2[\"late\"]")) }
        server.client.close()
    }

    @Test
    fun closeSendsTheEngineCloseAndFailsLaterWrites() = realTime {
        val server = ScriptedServer()
        val connection = server.connect()
        val received = Received(this, connection)

        connection.close()
        assertEquals("1", server.posts.receive())
        assertNull(received.ended.await())
        assertFailsWith<IllegalStateException> { connection.send(EnginePayload.Text("2[\"late\"]")) }
        server.client.close()
    }

    @Test
    fun invalidHandshakesAreRejected() = realTime {
        for ((open, status) in listOf(
            OPEN to HttpStatusCode.BadRequest,
            "4{}" to HttpStatusCode.OK,
            "0{\"upgrades\":[],\"pingInterval\":1,\"pingTimeout\":1}" to HttpStatusCode.OK,
            "0{\"sid\":\"s\",\"pingInterval\":0,\"pingTimeout\":1}" to HttpStatusCode.OK,
        )) {
            val server = ScriptedServer(open, status)
            assertFailsWith<Exception>("Expected rejection of $status $open") {
                EngineConnector(server.client).connect(
                    "http://example.test",
                    ClientOptions(transports = listOf(Transport.Polling)),
                )
            }
            server.client.close()
        }
    }

    @Test
    fun failedUpgradeResumesPollingAndReleasesWritesHeldDuringTheProbe() = realTime {
        val server = ScriptedServer(open = OPEN.replace("\"upgrades\":[]", "\"upgrades\":[\"websocket\"]"))
        val connection = server.connect()
        val received = Received(this, connection)
        server.probeStarted.await()

        // The server finishes the outstanding poll with NOOP; polling then pauses for the probe.
        server.polls.send("6")
        delay(100)
        assertEquals(1, server.pollRequests)
        assertTrue(!connection.writable)
        val held = launch { connection.send(EnginePayload.Text("2[\"held\"]")) }
        delay(50)
        assertNull(server.posts.tryReceive().getOrNull(), "writes wait while the upgrade is undecided")

        server.failProbe.complete(Unit)
        assertEquals("42[\"held\"]", server.posts.receive())
        held.join()
        server.polls.send("4after")
        // Delivered by a poll issued after the failed probe; the loop has already polled again.
        assertEquals("after", received.nextText())

        connection.close()
        server.client.close()
    }

    private companion object {
        const val OPEN = "0{\"sid\":\"s\",\"upgrades\":[],\"pingInterval\":60000,\"pingTimeout\":60000,\"maxPayload\":1000000}"
    }
}
