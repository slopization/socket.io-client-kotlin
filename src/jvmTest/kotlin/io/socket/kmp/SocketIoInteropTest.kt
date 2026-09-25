package io.socket.kmp

import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.delay
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.JsonPrimitive
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertIs

/** Run against interop/server.cjs by setting SOCKET_IO_TEST_URL. */
class SocketIoInteropTest {
    @Test
    fun pollingAndWebSocketAgainstJavaScriptServer() = runBlocking {
        val endpoint = System.getenv("SOCKET_IO_TEST_URL") ?: return@runBlocking
        for (transport in listOf(Transport.Polling, Transport.WebSocket)) {
            val client = socketIoClient(
                endpoint,
                this,
                ClientOptions(transports = if (transport == Transport.Polling)
                    listOf(Transport.Polling, Transport.WebSocket) else listOf(Transport.WebSocket)),
            )
            try {
                val socket = client.socket()
                val connection = withTimeout(20_000) { socket.connect() }
                assertFalse(connection.recovered)
                assertIs<SocketState.Connected>(socket.state.value)
                withTimeout(10_000) {
                    while (true) {
                        val activeTransport = socket.emitWithAck("transport").single()
                        if (activeTransport == SocketValue.Json(JsonPrimitive("websocket"))) break
                        delay(100)
                    }
                }
                // Java ConnectionTest.receiveUTF8MultibyteCharacters and JS connection.ts.
                val unicode = SocketValue.Json(JsonPrimitive("한글 🧪"))
                val answer = withTimeout(20_000) { socket.emitWithAck("echo", listOf(unicode)) }
                assertEquals(listOf(unicode), answer)
                val falseValue = SocketValue.Json(JsonPrimitive(false))
                assertEquals(listOf(falseValue), socket.emitWithAck("echo", listOf(falseValue)))
                val binary = SocketValue.Binary(byteArrayOf(0, 1, 2, 127, -1))
                val binaryAnswer = withTimeout(20_000) { socket.emitWithAck("binary", listOf(binary)) }
                assertEquals(listOf(binary), binaryAnswer)
            } finally {
                client.close()
            }
        }
    }
}
