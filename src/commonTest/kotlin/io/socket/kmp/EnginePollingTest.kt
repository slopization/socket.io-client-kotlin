package io.socket.kmp

import io.ktor.client.HttpClient
import io.ktor.client.engine.mock.MockEngine
import io.ktor.client.engine.mock.respond
import io.ktor.http.HttpMethod
import io.ktor.http.content.TextContent
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.test.runTest
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlin.test.Test
import kotlin.test.assertEquals

/** engine.io-client/lib/transports/polling.ts: queued packets are written together, within maxPayload. */
class EnginePollingTest {
    private class PollingServer(maxPayload: Int) {
        val posts = Channel<String>(Channel.UNLIMITED)
        val firstPostStarted = CompletableDeferred<Unit>()
        val releaseFirstPost = CompletableDeferred<Unit>()
        private var postCount = 0

        val client = HttpClient(MockEngine { request ->
            when (request.method) {
                HttpMethod.Get -> if (request.url.parameters["sid"] == null) {
                    respond(
                        "0{\"sid\":\"s\",\"upgrades\":[],\"pingInterval\":60000," +
                            "\"pingTimeout\":60000,\"maxPayload\":$maxPayload}",
                    )
                } else {
                    awaitCancellation()
                }
                else -> {
                    val body = (request.body as TextContent).text
                    if (postCount++ == 0) {
                        firstPostStarted.complete(Unit)
                        releaseFirstPost.await()
                    }
                    posts.send(body)
                    respond("ok")
                }
            }
        })

        suspend fun connect(): EngineConnection = EngineConnector(client).connect(
            "http://example.test",
            ClientOptions(transports = listOf(Transport.Polling)),
        )
    }

    @Test
    fun packetsQueuedDuringAWriteShareTheNextRequest() = runTest {
        val server = PollingServer(maxPayload = 1_000_000)
        // The session runs on real threads, so keep its timeouts out of virtual time.
        withContext(Dispatchers.Default) {
            val connection = server.connect()
            withTimeout(10_000) {
                launch { connection.send(EnginePayload.Text("2[\"a\"]")) }
                server.firstPostStarted.await()
                launch {
                    connection.sendAll(
                        listOf(EnginePayload.Text("51-[\"b\",{\"_placeholder\":true,\"num\":0}]"), EnginePayload.Binary(byteArrayOf(1, 2))),
                    )
                }
                delay(100)
                launch { connection.send(EnginePayload.Text("2[\"c\"]")) }
                delay(100)
                server.releaseFirstPost.complete(Unit)

                assertEquals("42[\"a\"]", server.posts.receive())
                assertEquals(
                    "451-[\"b\",{\"_placeholder\":true,\"num\":0}]\u001ebAQI=\u001e42[\"c\"]",
                    server.posts.receive(),
                )
            }
            connection.close()
        }
        server.client.close()
    }

    @Test
    fun batchesStayWithinMaxPayload() = runTest {
        val server = PollingServer(maxPayload = 12)
        // The session runs on real threads, so keep its timeouts out of virtual time.
        withContext(Dispatchers.Default) {
            val connection = server.connect()
            withTimeout(10_000) {
                launch { connection.send(EnginePayload.Text("2[\"a\"]")) }
                server.firstPostStarted.await()
                launch { connection.send(EnginePayload.Text("2[\"b\"]")) }
                delay(100)
                launch { connection.send(EnginePayload.Text("2[\"c\"]")) }
                delay(100)
                server.releaseFirstPost.complete(Unit)

                assertEquals(listOf("42[\"a\"]", "42[\"b\"]", "42[\"c\"]"), List(3) { server.posts.receive() })
            }
            connection.close()
        }
        server.client.close()
    }
}
