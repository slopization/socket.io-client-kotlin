package io.socket.kmp

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertIs
import kotlin.test.assertNotNull

/**
 * Live equivalents of Java SocketTest.shouldAcceptAnAuthOption / shouldFireAnErrorEventOnMiddlewareFailure
 * and JS socket.ts query/auth/namespace/emit-order/ACK cases. Requires interop/server.cjs.
 */
class ClientProtocolParityTest {
    @Test
    fun namespacesShareEngineAndKeepAuthSeparateFromEncodedQuery() = runBlocking {
        val endpoint = System.getenv("SOCKET_IO_TEST_URL") ?: return@runBlocking
        val client = socketIoClient(
            endpoint,
            this,
            ClientOptions(query = mapOf("&a" to "&=?a")),
        )
        try {
            val root = client.socket()
            var sharedEngineId: SocketValue? = null
            val parity = client.socket("/parity", NamespaceOptions(auth = {
                buildJsonObject { put("token", "secret") }
            }))
            withTimeout(15_000) {
                root.connect()
                parity.connect()
                sharedEngineId = root.emitWithAck("engineId").single()
                assertEquals(sharedEngineId, parity.emitWithAck("engineId").single())

                val handshake = assertIs<SocketValue.Object>(parity.emitWithAck("handshake").single())
                val query = assertIs<SocketValue.Object>(handshake.values["query"])
                val auth = assertIs<SocketValue.Object>(handshake.values["auth"])
                assertEquals(SocketValue.Json(JsonPrimitive("&=?a")), query.values["&a"])
                assertEquals(SocketValue.Json(JsonPrimitive("secret")), auth.values["token"])
                assertEquals(null, query.values["token"])
            }

            val denied = client.socket("/denied")
            val failure = try {
                withTimeout(15_000) { denied.connect() }
                error("Expected namespace middleware to reject the connection")
            } catch (error: ConnectionRejectedException) {
                error
            }
            assertEquals("auth failed", failure.message)
            val details = assertIs<SocketValue.Object>(failure.data)
            assertEquals(SocketValue.Json(JsonPrimitive(403)), details.values["code"])
            assertEquals(SocketValue.Json(JsonPrimitive("denied")), details.values["reason"])
            assertIs<SocketState.Failed>(denied.state.value)

            // connection.ts: disconnecting one namespace must keep the shared engine alive.
            parity.disconnect()
            withTimeout(15_000) { assertEquals(sharedEngineId, root.emitWithAck("engineId").single()) }
        } finally {
            client.close()
        }
    }

    @Test
    fun bufferedAckPrecedesPostConnectAckAndIncomingAckIsDelivered() = runBlocking {
        val endpoint = System.getenv("SOCKET_IO_TEST_URL") ?: return@runBlocking
        val client = socketIoClient(endpoint, this)
        try {
            val socket = client.socket("/parity")
            val first = async(start = CoroutineStart.UNDISPATCHED) {
                socket.emitWithAck("sequence", listOf(SocketValue.Json(JsonPrimitive("first"))))
            }
            withTimeout(15_000) {
                socket.connect()
                assertEquals(listOf(SocketValue.Json(JsonPrimitive(1))), first.await())
                assertEquals(
                    listOf(SocketValue.Json(JsonPrimitive(2))),
                    socket.emitWithAck("sequence", listOf(SocketValue.Json(JsonPrimitive("second")))),
                )

                val replySeen = CompletableDeferred<List<SocketValue>>()
                socket.on("needsAck") { event ->
                    launch {
                        assertNotNull(event.ack).reply(listOf(SocketValue.Json(JsonPrimitive("answer"))))
                    }
                }
                socket.on("replySeen") { replySeen.complete(it.args) }
                socket.emit("requestServerAck")
                // The interop server enables connection state recovery, which appends an offset.
                assertEquals(SocketValue.Json(JsonPrimitive("answer")), replySeen.await().first())
            }
        } finally {
            client.close()
        }
    }
}
