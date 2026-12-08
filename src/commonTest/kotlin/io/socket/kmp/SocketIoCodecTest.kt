package io.socket.kmp

import kotlinx.serialization.json.JsonPrimitive
import kotlin.test.Test
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith
import kotlin.test.assertIs
import kotlin.test.assertNull

class SocketIoCodecTest {
    @Test
    fun protocolFiveTextPackets() {
        val connect = SocketPacket(PacketType.CONNECT, "/chat", data = SocketValue.Object(
            mapOf("token" to SocketValue.Json(JsonPrimitive("secret"))),
        ))
        assertEquals("0/chat,{\"token\":\"secret\"}", SocketIoCodec.encode(connect).single().text())

        val event = SocketPacket(PacketType.EVENT, "/chat", id = 7, data = SocketValue.Array(
            listOf(SocketValue.Json(JsonPrimitive("message")), SocketValue.Json(JsonPrimitive(42))),
        ))
        assertEquals("2/chat,7[\"message\",42]", SocketIoCodec.encode(event).single().text())
        assertEquals(event, SocketIoCodec.Decoder().add(EnginePayload.Text("2/chat,7[\"message\",42]")))

        assertEquals(
            SocketPacket(PacketType.ACK, "/chat", 7, SocketValue.Array(listOf(SocketValue.Json(JsonPrimitive("ok"))))),
            SocketIoCodec.Decoder().add(EnginePayload.Text("3/chat,7[\"ok\"]")),
        )
        assertEquals(SocketPacket(PacketType.DISCONNECT), SocketIoCodec.Decoder().add(EnginePayload.Text("1")))
    }

    @Test
    fun nestedBinaryIsDeconstructedAndReassembledInOrder() {
        val first = byteArrayOf(0, 1, -1)
        val second = byteArrayOf(2, 3)
        val packet = SocketPacket(PacketType.EVENT, "/files", id = 12, data = SocketValue.Array(
            listOf(
                SocketValue.Json(JsonPrimitive("upload")),
                SocketValue.Object(mapOf(
                    "parts" to SocketValue.Array(listOf(
                        SocketValue.Binary(first),
                        SocketValue.Object(mapOf("nested" to SocketValue.Binary(second))),
                    )),
                )),
            ),
        ))

        val frames = SocketIoCodec.encode(packet)
        assertEquals(
            "52-/files,12[\"upload\",{\"parts\":[{\"_placeholder\":true,\"num\":0},{\"nested\":{\"_placeholder\":true,\"num\":1}}]}]",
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
    fun binaryAcknowledgementAndPartialReset() {
        val header = EnginePayload.Text("61-9[{\"_placeholder\":true,\"num\":0}]")
        val decoder = SocketIoCodec.Decoder()
        assertNull(decoder.add(header))
        assertFailsWith<IllegalArgumentException> { decoder.add(EnginePayload.Text("1")) }
        decoder.reset()
        assertNull(decoder.add(header))
        assertEquals(
            SocketPacket(PacketType.ACK, id = 9, data = SocketValue.Array(listOf(SocketValue.Binary(byteArrayOf(5))))),
            decoder.add(EnginePayload.Binary(byteArrayOf(5))),
        )
    }

    @Test
    fun malformedHeadersAndPayloadsAreRejected() {
        val invalid = listOf(
            "", "9", "5-[]", "50-[]", "511-[]", "51-[\"event\",{\"_placeholder\":true,\"num\":1}]",
            "2[]", "2[\"connect\"]", "3{}", "1{}", "4[]", "2/chat,9999999999999999999[\"event\"]",
        )
        for (header in invalid) {
            assertFailsWith<IllegalArgumentException>("Expected rejection of $header") {
                SocketIoCodec.Decoder().add(EnginePayload.Text(header))
            }
        }
        assertFailsWith<IllegalArgumentException> {
            SocketIoCodec.Decoder().add(EnginePayload.Binary(byteArrayOf(1)))
        }
    }

    @Test
    fun attachmentLimitIsConfigurable() {
        val header = EnginePayload.Text("51-[\"file\",{\"_placeholder\":true,\"num\":0}]")
        assertFailsWith<IllegalArgumentException> { SocketIoCodec.Decoder(maxAttachments = 0) }
        assertFailsWith<IllegalArgumentException> { ClientOptions(maxBinaryAttachments = 0) }
        assertFailsWith<IllegalArgumentException> { SocketIoCodec.Decoder(maxAttachments = 1).add(
            EnginePayload.Text("52-[\"file\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]"),
        ) }
        assertNull(SocketIoCodec.Decoder(maxAttachments = 1).add(header))
    }

    @Test
    fun moreThanDefaultAttachmentLimitRoundTripsWhenConfigured() {
        val attachments = (0..10).map { SocketValue.Binary(byteArrayOf(it.toByte())) }
        val packet = SocketPacket(
            PacketType.EVENT,
            data = SocketValue.Array(listOf(SocketValue.Json(JsonPrimitive("files"))) + attachments),
        )
        val frames = SocketIoCodec.encode(packet)

        assertFailsWith<IllegalArgumentException> { SocketIoCodec.Decoder().add(frames.first()) }

        val decoder = SocketIoCodec.Decoder(maxAttachments = attachments.size)
        assertNull(decoder.add(frames.first()))
        frames.drop(1).dropLast(1).forEach { assertNull(decoder.add(it)) }
        assertEquals(packet, decoder.add(frames.last()))
    }

    @Test
    fun placeholdersAcceptIntegralNumbersAndUnreferencedAttachmentsLikeSocketIoParser() {
        // socket.io-parser checks `typeof num === "number"` and does not require every attachment to be referenced.
        val decoder = SocketIoCodec.Decoder()
        assertNull(decoder.add(EnginePayload.Text("52-[\"file\",{\"_placeholder\":true,\"num\":0.0}]")))
        assertNull(decoder.add(EnginePayload.Binary(byteArrayOf(1))))
        val packet = decoder.add(EnginePayload.Binary(byteArrayOf(2)))
        assertEquals(
            SocketPacket(
                PacketType.EVENT,
                data = SocketValue.Array(listOf(SocketValue.Json(JsonPrimitive("file")), SocketValue.Binary(byteArrayOf(1)))),
            ),
            packet,
        )
        assertFailsWith<IllegalArgumentException> {
            SocketIoCodec.Decoder().add(EnginePayload.Text("51-[\"file\",{\"_placeholder\":true,\"num\":0.5}]"))
        }
    }

    private fun EnginePayload.text(): String = assertIs<EnginePayload.Text>(this).text
}
