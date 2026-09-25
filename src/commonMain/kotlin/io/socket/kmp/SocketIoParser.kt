package io.socket.kmp

/**
 * Encodes and decodes Socket.IO protocol packets.
 *
 * A parser instance may be shared by all connections created by a client. It must therefore keep
 * connection-specific decoding state in the [SocketIoPacketDecoder] returned by [createDecoder],
 * rather than in the parser itself.
 */
public interface SocketIoParser {
    /** Encodes one logical Socket.IO packet into Engine.IO message payloads, in write order. */
    public fun encode(packet: SocketIoPacket): List<SocketIoPayload>

    /**
     * Creates decoding state for one Engine.IO connection.
     *
     * [maxBinaryAttachments] is the client-configured safety limit. Custom parsers should enforce
     * it when their wire format supports binary attachments.
     */
    public fun createDecoder(maxBinaryAttachments: Int): SocketIoPacketDecoder
}

/** Connection-scoped state used by a [SocketIoParser] to decode Engine.IO message payloads. */
public interface SocketIoPacketDecoder {
    /**
     * Adds one Engine.IO message payload, returning a packet when it is complete or `null` while
     * more payloads are required.
     */
    public fun add(payload: SocketIoPayload): SocketIoPacket?

    /** Discards incomplete decoding state when the Engine.IO connection ends. */
    public fun reset()
}

/** Socket.IO protocol revision 5 packet types. */
public enum class SocketIoPacketType {
    CONNECT,
    DISCONNECT,
    EVENT,
    ACK,
    CONNECT_ERROR,
    BINARY_EVENT,
    BINARY_ACK,
}

/** A Socket.IO packet before encoding or after complete decoding. */
public data class SocketIoPacket(
    public val type: SocketIoPacketType,
    public val namespace: String = "/",
    public val id: Int? = null,
    public val data: SocketValue? = null,
)

/** The text or binary body of one Engine.IO message passed to a [SocketIoParser]. */
public sealed interface SocketIoPayload {
    public data class Text(public val text: String) : SocketIoPayload

    public class Binary(bytes: ByteArray) : SocketIoPayload {
        public val bytes: ByteArray = bytes.copyOf()

        override fun equals(other: Any?): Boolean = other is Binary && bytes.contentEquals(other.bytes)
        override fun hashCode(): Int = bytes.contentHashCode()
        override fun toString(): String = "Binary(${bytes.size} bytes)"
    }
}

/** The built-in Socket.IO protocol revision 5 parser. */
public object DefaultSocketIoParser : SocketIoParser {
    override fun encode(packet: SocketIoPacket): List<SocketIoPayload> =
        SocketIoCodec.encode(packet.toInternal()).map(EnginePayload::toPublic)

    override fun createDecoder(maxBinaryAttachments: Int): SocketIoPacketDecoder {
        val decoder = SocketIoCodec.Decoder(maxAttachments = maxBinaryAttachments)
        return object : SocketIoPacketDecoder {
            override fun add(payload: SocketIoPayload): SocketIoPacket? =
                decoder.add(payload.toInternal())?.toPublic()

            override fun reset() {
                decoder.reset()
            }
        }
    }
}

internal fun SocketPacket.toPublic(): SocketIoPacket = SocketIoPacket(
    type = type.toPublic(),
    namespace = namespace,
    id = id,
    data = data,
)

internal fun SocketIoPacket.toInternal(): SocketPacket = SocketPacket(
    type = type.toInternal(),
    namespace = namespace,
    id = id,
    data = data,
)

private fun PacketType.toPublic(): SocketIoPacketType = when (this) {
    PacketType.CONNECT -> SocketIoPacketType.CONNECT
    PacketType.DISCONNECT -> SocketIoPacketType.DISCONNECT
    PacketType.EVENT -> SocketIoPacketType.EVENT
    PacketType.ACK -> SocketIoPacketType.ACK
    PacketType.CONNECT_ERROR -> SocketIoPacketType.CONNECT_ERROR
    PacketType.BINARY_EVENT -> SocketIoPacketType.BINARY_EVENT
    PacketType.BINARY_ACK -> SocketIoPacketType.BINARY_ACK
}

private fun SocketIoPacketType.toInternal(): PacketType = when (this) {
    SocketIoPacketType.CONNECT -> PacketType.CONNECT
    SocketIoPacketType.DISCONNECT -> PacketType.DISCONNECT
    SocketIoPacketType.EVENT -> PacketType.EVENT
    SocketIoPacketType.ACK -> PacketType.ACK
    SocketIoPacketType.CONNECT_ERROR -> PacketType.CONNECT_ERROR
    SocketIoPacketType.BINARY_EVENT -> PacketType.BINARY_EVENT
    SocketIoPacketType.BINARY_ACK -> PacketType.BINARY_ACK
}

internal fun EnginePayload.toPublic(): SocketIoPayload = when (this) {
    is EnginePayload.Text -> SocketIoPayload.Text(text)
    is EnginePayload.Binary -> SocketIoPayload.Binary(bytes)
}

internal fun SocketIoPayload.toInternal(): EnginePayload = when (this) {
    is SocketIoPayload.Text -> EnginePayload.Text(text)
    is SocketIoPayload.Binary -> EnginePayload.Binary(bytes)
}
