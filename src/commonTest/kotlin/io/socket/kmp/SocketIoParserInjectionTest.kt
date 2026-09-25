package io.socket.kmp

import kotlinx.coroutines.ExperimentalCoroutinesApi
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.receiveAsFlow
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import kotlinx.serialization.json.JsonPrimitive
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertNull
import kotlin.test.assertTrue

@OptIn(ExperimentalCoroutinesApi::class)
class SocketIoParserInjectionTest {
    @Test
    fun clientUsesCustomParserForBothDirectionsAndResetsItsDecoder() = runTest {
        val parser = RecordingParser()
        val engine = ParserEngine()
        val client = SocketIoClientImpl(
            endpoint = "https://example.test",
            scope = backgroundScope,
            options = ClientOptions(parser = parser, maxBinaryAttachments = 16, reconnection = null),
            suppliedClient = null,
        ) { _, _ -> engine }
        val socket = client.socket("/custom")

        val connecting = async { socket.connect() }
        runCurrent()
        assertEquals(SocketIoPayload.Text("custom:CONNECT:/custom"), engine.nextSent())
        assertEquals(
            SocketIoPacket(SocketIoPacketType.CONNECT, "/custom", data = SocketValue.Object(emptyMap())),
            parser.encoded.single(),
        )

        engine.receive(SocketIoPayload.Text("custom:connected:/custom"))
        runCurrent()
        assertEquals("custom-id", connecting.await().id)
        assertEquals(1, parser.decoders.size)
        assertEquals(listOf(16), parser.decoderLimits)

        client.close()
        runCurrent()
        assertTrue(parser.decoders.single().wasReset)
    }

    @Test
    fun defaultParserRoundTripsTextPacket() {
        val packet = SocketIoPacket(
            type = SocketIoPacketType.EVENT,
            namespace = "/chat",
            id = 4,
            data = SocketValue.Array(
                listOf(SocketValue.Json(JsonPrimitive("message")), SocketValue.Json(JsonPrimitive("hello"))),
            ),
        )

        val encoded = DefaultSocketIoParser.encode(packet)
        val decoder = DefaultSocketIoParser.createDecoder(maxBinaryAttachments = 10)

        assertEquals(listOf(SocketIoPayload.Text("2/chat,4[\"message\",\"hello\"]")), encoded)
        assertEquals(packet, decoder.add(encoded.single()))
    }

    @Test
    fun defaultParserRoundTripsBinaryPacket() {
        val bytes = byteArrayOf(1, 2, 3)
        val packet = SocketIoPacket(
            type = SocketIoPacketType.EVENT,
            data = SocketValue.Array(
                listOf(SocketValue.Json(JsonPrimitive("binary")), SocketValue.Binary(bytes)),
            ),
        )

        val encoded = DefaultSocketIoParser.encode(packet)
        assertEquals(
            SocketIoPayload.Text("51-[\"binary\",{\"_placeholder\":true,\"num\":0}]"),
            encoded[0],
        )
        assertContentEquals(bytes, (encoded[1] as SocketIoPayload.Binary).bytes)

        val decoder = DefaultSocketIoParser.createDecoder(maxBinaryAttachments = 10)
        assertNull(decoder.add(encoded[0]))
        assertEquals(packet, decoder.add(encoded[1]))
    }

    @Test
    fun defaultDecoderResetDiscardsConnectionState() {
        val decoder = DefaultSocketIoParser.createDecoder(maxBinaryAttachments = 10)

        assertNull(decoder.add(SocketIoPayload.Text("51-[\"binary\",{\"_placeholder\":true,\"num\":0}]")))
        decoder.reset()

        assertEquals(
            SocketIoPacket(SocketIoPacketType.DISCONNECT),
            decoder.add(SocketIoPayload.Text("1")),
        )
    }

    @Test
    fun publicPayloadCopiesBinaryInput() {
        val source = byteArrayOf(1, 2, 3)
        val payload = SocketIoPayload.Binary(source)

        source[0] = 9

        assertContentEquals(byteArrayOf(1, 2, 3), payload.bytes)
    }
}

private class RecordingParser : SocketIoParser {
    val encoded = mutableListOf<SocketIoPacket>()
    val decoders = mutableListOf<RecordingDecoder>()
    val decoderLimits = mutableListOf<Int>()

    override fun encode(packet: SocketIoPacket): List<SocketIoPayload> {
        encoded += packet
        return listOf(SocketIoPayload.Text("custom:${packet.type}:${packet.namespace}"))
    }

    override fun createDecoder(maxBinaryAttachments: Int): SocketIoPacketDecoder {
        decoderLimits += maxBinaryAttachments
        return RecordingDecoder().also(decoders::add)
    }
}

private class RecordingDecoder : SocketIoPacketDecoder {
    var wasReset = false

    override fun add(payload: SocketIoPayload): SocketIoPacket? {
        val text = (payload as? SocketIoPayload.Text)?.text ?: return null
        val namespace = text.removePrefix("custom:connected:")
        return SocketIoPacket(
            type = SocketIoPacketType.CONNECT,
            namespace = namespace,
            data = SocketValue.Object(mapOf("sid" to SocketValue.Json(JsonPrimitive("custom-id")))),
        )
    }

    override fun reset() {
        wasReset = true
    }
}

private class ParserEngine : EngineConnection {
    private val received = Channel<EnginePayload>(Channel.UNLIMITED)
    private val sent = Channel<EnginePayload>(Channel.UNLIMITED)
    override val incoming: Flow<EnginePayload> = received.receiveAsFlow()
    override val writable: Boolean = true

    override suspend fun send(payload: EnginePayload) {
        sent.send(payload)
    }

    suspend fun nextSent(): SocketIoPayload = sent.receive().toPublic()

    suspend fun receive(payload: SocketIoPayload) {
        received.send(payload.toInternal())
    }

    override suspend fun close() {
        received.close()
    }
}
