package io.socket.kmp

import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonPrimitive
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNull

/** Wire fixtures adapted from the JavaScript client monorepo's parser tests. */
class JsProtocolParityTest {
    @Test
    fun socketIoParserTextPacketFixtures() {
        // packages/socket.io-parser/test/parser.js: connection, disconnection, event, ack, and connect error.
        val fixtures = listOf(
            SocketPacket(PacketType.CONNECT, "/woot", data = obj("token" to str("123"))) to
                "0/woot,{\"token\":\"123\"}",
            SocketPacket(PacketType.DISCONNECT, "/woot") to "1/woot,",
            SocketPacket(PacketType.EVENT, data = arr(str("a"), num(1), obj())) to "2[\"a\",1,{}]",
            // JavaScript allows an integer event name at the packet level.
            SocketPacket(PacketType.EVENT, data = arr(num(1), str("a"), obj())) to "2[1,\"a\",{}]",
            SocketPacket(PacketType.EVENT, "/test", 1, arr(str("a"), num(1), obj())) to
                "2/test,1[\"a\",1,{}]",
            SocketPacket(PacketType.ACK, id = 123, data = arr(str("a"), num(1), obj())) to
                "3123[\"a\",1,{}]",
            SocketPacket(PacketType.CONNECT_ERROR, data = str("Unauthorized")) to "4\"Unauthorized\"",
            SocketPacket(PacketType.CONNECT_ERROR, data = obj("message" to str("Unauthorized"))) to
                "4{\"message\":\"Unauthorized\"}",
        )

        for ((packet, wire) in fixtures) {
            assertEquals(wire, SocketIoCodec.encode(packet).single().asText())
            assertEquals(packet, SocketIoCodec.Decoder().add(EnginePayload.Text(wire)))
        }
    }

    @Test
    fun binaryAcknowledgementRetainsNestedValuesAndAttachmentOrder() {
        // packages/socket.io-parser/test/buffer.js: encodes a binary ack with Buffer.
        // packages/socket.io-parser/test/arraybuffer.js: encodes deep binary JSON with null values.
        val first = byteArrayOf(0, 1, 2)
        val second = byteArrayOf(3, 4)
        val packet = SocketPacket(
            PacketType.ACK,
            "/back",
            127,
            arr(str("a"), obj("nested" to arr(SocketValue.Binary(first), SocketValue.Json(JsonNull))),
                SocketValue.Binary(second)),
        )
        val frames = SocketIoCodec.encode(packet)
        assertEquals(
            "62-/back,127[\"a\",{\"nested\":[{\"_placeholder\":true,\"num\":0},null]},{\"_placeholder\":true,\"num\":1}]",
            frames.first().asText(),
        )
        assertContentEquals(first, assertIs<EnginePayload.Binary>(frames[1]).bytes)
        assertContentEquals(second, assertIs<EnginePayload.Binary>(frames[2]).bytes)

        val decoder = SocketIoCodec.Decoder()
        assertNull(decoder.add(frames[0]))
        assertNull(decoder.add(frames[1]))
        assertEquals(packet, decoder.add(frames[2]))
    }

    @Test
    fun malformedJavaScriptParserFixturesAreRejected() {
        // packages/socket.io-parser/test/parser.js: throw an error upon parsing error.
        // packages/socket.io-parser/test/buffer.js: invalid placeholder num, binary data without a header.
        val malformed = listOf(
            "442[\"some\",\"data\"", // malformed JSON
            "0/admin,\"invalid\"", // CONNECT requires an object
            "0[]",
            "1/admin,{}", // DISCONNECT cannot carry data
            "2/admin,\"invalid", // malformed JSON
            "2/admin,{}", // EVENT requires an array
            "2[true,\"foo\"]", // EVENT requires a name
            "2[null,\"bar\"]",
            "2[\"connect\"]", // reserved name
            "2[\"disconnect\",\"123\"]",
            "5", "51", "50-", "5a-", "51.23-", // invalid attachment counts
            "51-[\"hello\",{\"_placeholder\":true,\"num\":\"splice\"}]",
            "51-[\"hello\",{\"_placeholder\":true,\"num\":1}]",
        )
        for (wire in malformed) {
            assertFailsWith<IllegalArgumentException>("Expected rejection of $wire") {
                SocketIoCodec.Decoder().add(EnginePayload.Text(wire))
            }
        }
        assertFailsWith<IllegalArgumentException> {
            SocketIoCodec.Decoder().add(EnginePayload.Binary(byteArrayOf(1, 2, 3)))
        }
    }

    @Test
    fun incompleteBinaryPacketRejectsTextThenCanDecodeAfterReset() {
        // packages/socket.io-parser/test/buffer.js: plaintext during binary reconstruction is invalid.
        // packages/socket.io-parser/test/parser.js: decoder resumes after destroy().
        val decoder = SocketIoCodec.Decoder()
        assertNull(decoder.add(EnginePayload.Text("51-[\"hello\",{\"_placeholder\":true,\"num\":0}]")))
        assertFailsWith<IllegalArgumentException> {
            decoder.add(EnginePayload.Text("2[\"hello\"]"))
        }
        decoder.reset()
        assertEquals(
            SocketPacket(PacketType.EVENT, data = arr(str("hello"))),
            decoder.add(EnginePayload.Text("2[\"hello\"]")),
        )
    }

    private fun EnginePayload.asText(): String = assertIs<EnginePayload.Text>(this).text
    private fun str(value: String): SocketValue = SocketValue.Json(JsonPrimitive(value))
    private fun num(value: Int): SocketValue = SocketValue.Json(JsonPrimitive(value))
    private fun arr(vararg values: SocketValue): SocketValue.Array = SocketValue.Array(values.toList())
    private fun obj(vararg entries: Pair<String, SocketValue>): SocketValue.Object = SocketValue.Object(mapOf(*entries))
}
