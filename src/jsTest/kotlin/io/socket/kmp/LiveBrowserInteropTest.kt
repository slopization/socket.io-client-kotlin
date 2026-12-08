package io.socket.kmp

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.DelicateCoroutinesApi
import kotlinx.coroutines.GlobalScope
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.promise
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs
import kotlin.test.assertNotEquals
import kotlin.test.assertTrue

/** Real Chrome/Karma network tests. Start `interop/server.cjs` on port 3000 first. */
@OptIn(DelicateCoroutinesApi::class)
class LiveBrowserInteropTest {
    private val endpoint = "http://127.0.0.1:3000"

    @Test
    fun pollingUpgradeAndDirectWebSocket() = GlobalScope.promise {
        if (!runningInBrowser()) return@promise
        for (transports in listOf(
            listOf(Transport.Polling, Transport.WebSocket),
            listOf(Transport.WebSocket),
        )) {
            val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
            val client = socketIoClient(endpoint, scope, ClientOptions(transports = transports))
            try {
                val socket = client.socket()
                val welcome = CompletableDeferred<IncomingEvent>()
                socket.on("welcome") { welcome.complete(it) }
                val connection = withTimeout(20_000) { socket.connect() }
                assertFalse(connection.recovered)
                assertIs<SocketState.Connected>(socket.state.value)
                // The interop server enables connection state recovery, which appends an offset.
                assertEquals(value("hello from JavaScript"), withTimeout(10_000) { welcome.await() }.args.first())
                assertEquals(listOf(value("한글 🧪")), socket.emitWithAck("echo", listOf(value("한글 🧪"))))
                assertEquals(listOf(SocketValue.Json(JsonPrimitive(false))), socket.emitWithAck("echo", listOf(SocketValue.Json(JsonPrimitive(false)))))
                val bytes = SocketValue.Binary(byteArrayOf(0, 1, 2, 127, -1))
                assertEquals(listOf(bytes), socket.emitWithAck("binary", listOf(bytes)))
                val transport = withTimeout(10_000) {
                    while (true) {
                        val active = socket.emitWithAck("transport").single()
                        if (active == value("websocket")) return@withTimeout active
                    }
                }
                assertEquals(value("websocket"), transport)
                val history = socket.emitWithAck("transportHistory").single()
                val expectedHistory = if (transports.first() == Transport.Polling) {
                    listOf(value("polling"), value("websocket"))
                } else {
                    listOf(value("websocket"))
                }
                assertEquals(SocketValue.Array(expectedHistory), history)
                socket.disconnect()
                assertEquals(SocketState.Disconnected, socket.state.value)
            } finally {
                client.close()
                scope.cancel()
            }
        }
    }

    @Test
    fun namespaceAuthBufferAndServerAck() = GlobalScope.promise {
        if (!runningInBrowser()) return@promise
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
        val client = socketIoClient(endpoint, scope, ClientOptions(query = mapOf("source" to "browser 🧪")))
        try {
            val root = client.socket()
            val parity = client.socket("/parity", NamespaceOptions(auth = {
                buildJsonObject { put("token", JsonPrimitive("browser-token")) }
            }))
            assertEquals(EmitResult.BufferedUntilConnected, parity.emit("sequence", listOf(value("buffered"))))
            val rootConnection = root.connect()
            val parityConnection = parity.connect()
            assertNotEquals(rootConnection.id, parityConnection.id)
            assertEquals(root.emitWithAck("engineId"), parity.emitWithAck("engineId"))
            assertEquals(listOf(value(2)), parity.emitWithAck("sequence", listOf(value("after-connect"))))

            val handshake = assertIs<SocketValue.Object>(parity.emitWithAck("handshake").single())
            val query = assertIs<SocketValue.Object>(handshake.values["query"])
            val auth = assertIs<SocketValue.Object>(handshake.values["auth"])
            assertEquals(value("browser 🧪"), query.values["source"])
            assertEquals(value("browser-token"), auth.values["token"])

            val needsAck = CompletableDeferred<IncomingEvent>()
            val replySeen = CompletableDeferred<IncomingEvent>()
            parity.on("needsAck") { needsAck.complete(it) }
            parity.on("replySeen") { replySeen.complete(it) }
            parity.emit("requestServerAck")
            val incoming = withTimeout(10_000) { needsAck.await() }
            assertEquals(listOf(value("question")), incoming.args)
            val ack = requireNotNull(incoming.ack)
            assertEquals(AckReplyResult.AcceptedForWrite, ack.reply(listOf(value("browser-reply"))))
            assertEquals(AckReplyResult.AlreadyReplied, ack.reply())
            assertEquals(value("browser-reply"), withTimeout(10_000) { replySeen.await() }.args.first())

            val denied = client.socket("/denied")
            val failure = runCatching { denied.connect() }.exceptionOrNull()
            assertIs<ConnectionRejectedException>(failure)
            assertEquals("auth failed", failure.message)
            val data = assertIs<SocketValue.Object>(failure.data)
            assertEquals(value(403), data.values["code"])
            assertTrue(root.state.value is SocketState.Connected)
        } finally {
            client.close()
            scope.cancel()
        }
    }

    private fun value(text: String) = SocketValue.Json(JsonPrimitive(text))
    private fun value(number: Int) = SocketValue.Json(JsonPrimitive(number))
}

private fun runningInBrowser(): Boolean = js("typeof window !== 'undefined' && typeof document !== 'undefined'")
