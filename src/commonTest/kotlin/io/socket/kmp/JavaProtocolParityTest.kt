package io.socket.kmp

import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonPrimitive
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNull

/**
 * Socket.IO protocol v5 fixtures migrated from socket.io-client-java.
 *
 * Source: src/test/java/io/socket/parser/ParserTest.java
 * Source: src/test/java/io/socket/parser/ByteArrayTest.java
 */
class JavaProtocolParityTest {
    @Test
    fun parserTextPacketFixturesRoundTrip() {
        // ParserTest.encodeConnection: CONNECT namespace /woot.
        assertRoundTrip(SocketPacket(PacketType.CONNECT, "/woot"), "0/woot,")

        // ParserTest.encodeDisconnection: DISCONNECT namespace /woot.
        assertRoundTrip(SocketPacket(PacketType.DISCONNECT, "/woot"), "1/woot,")

        // ParserTest.encodeEvent: ["a", 1, {}] on root and custom namespaces.
        val eventData = SocketValue.Array(
            listOf(
                SocketValue.Json(JsonPrimitive("a")),
                SocketValue.Json(JsonPrimitive(1)),
                SocketValue.Object(emptyMap()),
            ),
        )
        assertRoundTrip(SocketPacket(PacketType.EVENT, data = eventData), "2[\"a\",1,{}]")
        assertRoundTrip(SocketPacket(PacketType.EVENT, "/test", data = eventData), "2/test,[\"a\",1,{}]")

        // ParserTest.encodeAck: ACK id 123 with ["a", 1, {}].
        assertRoundTrip(SocketPacket(PacketType.ACK, id = 123, data = eventData), "3123[\"a\",1,{}]")
    }

    @Test
    fun parserBinaryEventFixturePreservesHeaderAndBytes() {
        // ByteArrayTest.encodeByteArray: /cool, id 23, ["abc", UTF-8 bytes for "abc"].
        val bytes = "abc".encodeToByteArray()
        val packet = SocketPacket(
            PacketType.EVENT,
            "/cool",
            id = 23,
            data = SocketValue.Array(
                listOf(SocketValue.Json(JsonPrimitive("abc")), SocketValue.Binary(bytes)),
            ),
        )

        val frames = SocketIoCodec.encode(packet)
        assertEquals(
            "51-/cool,23[\"abc\",{\"_placeholder\":true,\"num\":0}]",
            frames.first().text(),
        )
        assertContentEquals(bytes, assertIs<EnginePayload.Binary>(frames[1]).bytes)

        val decoder = SocketIoCodec.Decoder()
        assertNull(decoder.add(frames[0]))
        assertEquals(packet, decoder.add(frames[1]))
    }

    @Test
    fun parserBinaryEventWithZeroAckId() {
        // ByteArrayTest.encodeByteArray2: root namespace, id 0, and two raw bytes.
        val packet = SocketPacket(
            PacketType.EVENT,
            id = 0,
            data = SocketValue.Array(
                listOf(SocketValue.Json(JsonPrimitive("2")), SocketValue.Binary(byteArrayOf(0, 1))),
            ),
        )
        val frames = SocketIoCodec.encode(packet)
        assertEquals("51-0[\"2\",{\"_placeholder\":true,\"num\":0}]", frames.first().text())
        val decoder = SocketIoCodec.Decoder()
        assertNull(decoder.add(frames[0]))
        assertEquals(packet, decoder.add(frames[1]))
    }

    @Test
    fun parserDeepBinaryFixturePreservesAttachmentOrder() {
        // ByteArrayTest.encodeByteArrayDeepInJson: /deep, id 999,
        // [{a:"hi",b:{why:byte[3]},c:{a:"bye",b:{a:byte[6]}}}].
        // The Java source omits the required first event-name element; "event" adapts it to v5.
        val first = ByteArray(3)
        val second = ByteArray(6)
        val packet = SocketPacket(
            PacketType.EVENT,
            "/deep",
            id = 999,
            data = SocketValue.Array(
                listOf(
                    SocketValue.Json(JsonPrimitive("event")),
                    SocketValue.Object(
                        mapOf(
                            "a" to SocketValue.Json(JsonPrimitive("hi")),
                            "b" to SocketValue.Object(mapOf("why" to SocketValue.Binary(first))),
                            "c" to SocketValue.Object(
                                mapOf(
                                    "a" to SocketValue.Json(JsonPrimitive("bye")),
                                    "b" to SocketValue.Object(mapOf("a" to SocketValue.Binary(second))),
                                ),
                            ),
                        ),
                    ),
                ),
            ),
        )

        val frames = SocketIoCodec.encode(packet)
        assertEquals(
            "52-/deep,999[\"event\",{\"a\":\"hi\",\"b\":{\"why\":{\"_placeholder\":true,\"num\":0}},\"c\":{\"a\":\"bye\",\"b\":{\"a\":{\"_placeholder\":true,\"num\":1}}}}]",
            frames.first().text(),
        )
        assertContentEquals(first, assertIs<EnginePayload.Binary>(frames[1]).bytes)
        assertContentEquals(second, assertIs<EnginePayload.Binary>(frames[2]).bytes)

        val decoder = SocketIoCodec.Decoder()
        assertNull(decoder.add(frames[0]))
        assertNull(decoder.add(frames[1]))
        assertEquals(packet, decoder.add(frames[2]))
    }

    @Test
    fun parserBinaryWithNullFixtureRetainsNullAndAttachment() {
        // ByteArrayTest.encodeDeepBinaryJSONWithNullValue: root namespace, id 600,
        // [{a:"b",c:4,e:{g:null},h:byte[9]}].
        // The Java source omits the required first event-name element; "event" adapts it to v5.
        val bytes = ByteArray(9)
        val packet = SocketPacket(
            PacketType.EVENT,
            id = 600,
            data = SocketValue.Array(
                listOf(
                    SocketValue.Json(JsonPrimitive("event")),
                    SocketValue.Object(
                        mapOf(
                            "a" to SocketValue.Json(JsonPrimitive("b")),
                            "c" to SocketValue.Json(JsonPrimitive(4)),
                            "e" to SocketValue.Object(mapOf("g" to SocketValue.Json(JsonNull))),
                            "h" to SocketValue.Binary(bytes),
                        ),
                    ),
                ),
            ),
        )

        val frames = SocketIoCodec.encode(packet)
        assertEquals(
            "51-600[\"event\",{\"a\":\"b\",\"c\":4,\"e\":{\"g\":null},\"h\":{\"_placeholder\":true,\"num\":0}}]",
            frames.first().text(),
        )
        assertContentEquals(bytes, assertIs<EnginePayload.Binary>(frames[1]).bytes)

        val decoder = SocketIoCodec.Decoder()
        assertNull(decoder.add(frames[0]))
        assertEquals(packet, decoder.add(frames[1]))
    }

    @Test
    fun parserBinaryAcknowledgementFixtureRetainsNullAndAttachment() {
        // ByteArrayTest.encodeBinaryAckWithByteArray: /back, id 127,
        // ["a", null, UTF-8 bytes for "xxx", {}].
        val bytes = "xxx".encodeToByteArray()
        val packet = SocketPacket(
            PacketType.ACK,
            "/back",
            id = 127,
            data = SocketValue.Array(
                listOf(
                    SocketValue.Json(JsonPrimitive("a")),
                    SocketValue.Json(JsonNull),
                    SocketValue.Binary(bytes),
                    SocketValue.Object(emptyMap()),
                ),
            ),
        )

        val frames = SocketIoCodec.encode(packet)
        assertEquals(
            "61-/back,127[\"a\",null,{\"_placeholder\":true,\"num\":0},{}]",
            frames.first().text(),
        )
        assertContentEquals(bytes, assertIs<EnginePayload.Binary>(frames[1]).bytes)

        val decoder = SocketIoCodec.Decoder()
        assertNull(decoder.add(frames[0]))
        assertEquals(packet, decoder.add(frames[1]))
    }

    @Test
    fun parserDecoderResetDiscardsPartialBinaryPacket() {
        // ByteArrayTest.cleanItselfUpOnClose: destroy after the first of two attachments.
        // Its original data has no event name; "event" below is the required v5 adaptation.
        val decoder = SocketIoCodec.Decoder()
        assertNull(
            decoder.add(
                EnginePayload.Text(
                    "52-0[\"event\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]",
                ),
            ),
        )
        assertNull(decoder.add(EnginePayload.Binary(ByteArray(2))))

        decoder.reset()
        assertFailsWith<IllegalArgumentException> { decoder.add(EnginePayload.Binary(ByteArray(3))) }
    }

    private fun assertRoundTrip(packet: SocketPacket, fixture: String) {
        assertEquals(fixture, SocketIoCodec.encode(packet).single().text())
        assertEquals(packet, SocketIoCodec.Decoder().add(EnginePayload.Text(fixture)))
    }

    private fun EnginePayload.text(): String = assertIs<EnginePayload.Text>(this).text
}
