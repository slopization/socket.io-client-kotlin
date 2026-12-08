package io.socket.kmp

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.booleanOrNull
import kotlinx.serialization.json.doubleOrNull
import kotlinx.serialization.json.intOrNull
import kotlin.math.floor

/** Socket.IO protocol revision 5 packet types. Their wire values are their ordinals. */
internal enum class PacketType {
    CONNECT,
    DISCONNECT,
    EVENT,
    ACK,
    CONNECT_ERROR,
    BINARY_EVENT,
    BINARY_ACK,
}

internal data class SocketPacket(
    val type: PacketType,
    val namespace: String = "/",
    val id: Int? = null,
    val data: SocketValue? = null,
)

/** The Engine.IO message body; Engine.IO framing is owned by the transport. */
internal sealed interface EnginePayload {
    data class Text(val text: String) : EnginePayload

    class Binary(bytes: ByteArray) : EnginePayload {
        val bytes: ByteArray = bytes.copyOf()
    }
}

/**
 * Encodes and decodes Socket.IO protocol revision 5 packets. A binary packet consists of a text
 * header followed by exactly the announced number of binary Engine.IO messages.
 */
internal object SocketIoCodec {
    private val json = Json
    private const val defaultMaxAttachments = 10
    private val reservedEvents = setOf(
        "connect", "connect_error", "disconnect", "disconnecting", "newListener", "removeListener",
    )

    fun encode(packet: SocketPacket): List<EnginePayload> {
        require(packet.namespace.startsWith('/') && ',' !in packet.namespace) { "Invalid namespace" }
        require(packet.id == null || packet.id >= 0) { "Invalid acknowledgement ID" }
        val normalized = packet.data?.let(::normalize)
        validate(packet.type, normalized)

        val attachments = mutableListOf<EnginePayload.Binary>()
        val data = normalized?.let { deconstruct(it, attachments) }
        val type = when {
            attachments.isNotEmpty() && packet.type == PacketType.EVENT -> PacketType.BINARY_EVENT
            attachments.isNotEmpty() && packet.type == PacketType.ACK -> PacketType.BINARY_ACK
            else -> packet.type
        }
        require(attachments.isEmpty() || type == PacketType.BINARY_EVENT || type == PacketType.BINARY_ACK) {
            "Only events and acknowledgements may contain binary data"
        }
        require(type != PacketType.BINARY_EVENT && type != PacketType.BINARY_ACK || attachments.isNotEmpty()) {
            "Binary packets require an attachment"
        }

        val text = buildString {
            append(type.ordinal)
            if (type == PacketType.BINARY_EVENT || type == PacketType.BINARY_ACK) {
                append(attachments.size)
                append('-')
            }
            if (packet.namespace != "/") {
                append(packet.namespace)
                append(',')
            }
            packet.id?.let { append(it) }
            data?.let { append(json.encodeToString(JsonElement.serializer(), toJson(it))) }
        }
        return listOf(EnginePayload.Text(text)) + attachments
    }

    class Decoder(private val maxAttachments: Int = defaultMaxAttachments) {
        init {
            require(maxAttachments > 0) { "maxAttachments must be positive" }
        }

        private var pending: Pending? = null

        /** Returns a packet once complete, or null while waiting for binary attachments. */
        fun add(payload: EnginePayload): SocketPacket? = when (payload) {
            is EnginePayload.Text -> {
                require(pending == null) { "Text packet received before binary packet completed" }
                decodeText(payload.text)
            }
            is EnginePayload.Binary -> {
                val current = pending ?: throw IllegalArgumentException("Unexpected binary attachment")
                current.attachments += payload.bytes.copyOf()
                if (current.attachments.size < current.expected) null
                else {
                    pending = null
                    current.packet.copy(data = reconstruct(current.packet.data!!, current.attachments))
                }
            }
        }

        /** Discards an incomplete binary packet after a transport is closed or replaced. */
        fun reset() {
            pending = null
        }

        private fun decodeText(text: String): SocketPacket? {
            require(text.isNotEmpty()) { "Empty Socket.IO packet" }
            val typeNumber = text[0].digitToIntOrNull()
                ?: throw IllegalArgumentException("Invalid Socket.IO packet type")
            val type = PacketType.entries.getOrNull(typeNumber)
                ?: throw IllegalArgumentException("Unknown Socket.IO packet type: $typeNumber")
            var position = 1
            var expected = 0
            if (type == PacketType.BINARY_EVENT || type == PacketType.BINARY_ACK) {
                val start = position
                while (position < text.length && text[position] in '0'..'9') position++
                require(position > start && position < text.length && text[position] == '-') {
                    "Invalid binary attachment count"
                }
                expected = text.substring(start, position).toIntOrNull()
                    ?: throw IllegalArgumentException("Invalid binary attachment count")
                require(expected in 1..maxAttachments) { "Invalid binary attachment count: $expected" }
                position++
            }

            var namespace = "/"
            if (position < text.length && text[position] == '/') {
                val start = position
                while (position < text.length && text[position] != ',') position++
                namespace = text.substring(start, position)
                require(namespace.isNotEmpty()) { "Invalid namespace" }
                if (position < text.length) position++ // comma delimiter
            }
            val idStart = position
            while (position < text.length && text[position] in '0'..'9') position++
            val id = if (position > idStart) {
                text.substring(idStart, position).toIntOrNull()
                    ?: throw IllegalArgumentException("Invalid acknowledgement ID")
            } else null
            val data = if (position < text.length) {
                val element = try {
                    json.parseToJsonElement(text.substring(position))
                } catch (error: Exception) {
                    throw IllegalArgumentException("Invalid Socket.IO JSON payload", error)
                }
                fromJson(element)
            } else null
            validate(type, data)

            if (expected == 0) return SocketPacket(type, namespace, id, data)
            checkPlaceholders(data!!, expected)
            val normalType = if (type == PacketType.BINARY_EVENT) PacketType.EVENT else PacketType.ACK
            pending = Pending(SocketPacket(normalType, namespace, id, data), expected)
            return null
        }
    }

    private class Pending(val packet: SocketPacket, val expected: Int) {
        val attachments = mutableListOf<ByteArray>()
    }

    private fun normalize(value: SocketValue): SocketValue = when (value) {
        is SocketValue.Json -> fromJson(value.value)
        is SocketValue.Array -> SocketValue.Array(value.values.map(::normalize))
        is SocketValue.Object -> SocketValue.Object(value.values.mapValues { normalize(it.value) })
        is SocketValue.Binary -> value
    }

    private fun fromJson(element: JsonElement): SocketValue = when (element) {
        is JsonArray -> SocketValue.Array(element.map(::fromJson))
        is JsonObject -> SocketValue.Object(element.mapValues { fromJson(it.value) })
        else -> SocketValue.Json(element)
    }

    private fun toJson(value: SocketValue): JsonElement = when (value) {
        is SocketValue.Json -> value.value
        is SocketValue.Array -> JsonArray(value.values.map(::toJson))
        is SocketValue.Object -> JsonObject(value.values.mapValues { toJson(it.value) })
        is SocketValue.Binary -> throw IllegalArgumentException("Binary data must be deconstructed first")
    }

    private fun deconstruct(value: SocketValue, attachments: MutableList<EnginePayload.Binary>): SocketValue =
        when (value) {
            is SocketValue.Binary -> {
                val index = attachments.size
                attachments += EnginePayload.Binary(value.bytes)
                SocketValue.Object(
                    mapOf(
                        "_placeholder" to SocketValue.Json(JsonPrimitive(true)),
                        "num" to SocketValue.Json(JsonPrimitive(index)),
                    ),
                )
            }
            is SocketValue.Array -> SocketValue.Array(value.values.map { deconstruct(it, attachments) })
            is SocketValue.Object -> SocketValue.Object(value.values.mapValues { deconstruct(it.value, attachments) })
            is SocketValue.Json -> value
        }

    /** Rejects placeholders that point outside the announced attachments, as socket.io-parser does. */
    private fun checkPlaceholders(value: SocketValue, count: Int) {
        when (value) {
            is SocketValue.Array -> value.values.forEach { checkPlaceholders(it, count) }
            is SocketValue.Object -> {
                if (value.isPlaceholder()) {
                    val index = value.placeholderIndex()
                    require(index != null && index in 0 until count) { "Illegal binary placeholder" }
                } else value.values.values.forEach { checkPlaceholders(it, count) }
            }
            else -> Unit
        }
    }

    private fun reconstruct(value: SocketValue, attachments: List<ByteArray>): SocketValue = when (value) {
        is SocketValue.Array -> SocketValue.Array(value.values.map { reconstruct(it, attachments) })
        is SocketValue.Object -> {
            if (value.isPlaceholder()) {
                val index = value.placeholderIndex()
                require(index != null && index in attachments.indices) { "Illegal binary placeholder" }
                SocketValue.Binary(attachments[index])
            } else SocketValue.Object(value.values.mapValues { reconstruct(it.value, attachments) })
        }
        else -> value
    }

    private fun SocketValue.Object.isPlaceholder(): Boolean {
        val marker = (values["_placeholder"] as? SocketValue.Json)?.value as? JsonPrimitive
        return marker != null && !marker.isString && marker.booleanOrNull == true
    }

    /** Accepts any JSON number with an integral value (`0` or `0.0`), like JavaScript's `typeof num === "number"`. */
    private fun SocketValue.Object.placeholderIndex(): Int? {
        val number = ((values["num"] as? SocketValue.Json)?.value as? JsonPrimitive)?.takeUnless { it.isString }
            ?: return null
        number.intOrNull?.let { return it }
        val double = number.doubleOrNull ?: return null
        return if (double >= 0 && double <= Int.MAX_VALUE && double == floor(double)) double.toInt() else null
    }

    private fun validate(type: PacketType, data: SocketValue?) {
        when (type) {
            PacketType.CONNECT -> require(data == null || data is SocketValue.Object) { "CONNECT payload must be an object" }
            PacketType.DISCONNECT -> require(data == null) { "DISCONNECT must not contain data" }
            PacketType.EVENT, PacketType.BINARY_EVENT -> {
                val values = (data as? SocketValue.Array)?.values
                val first = values?.firstOrNull() as? SocketValue.Json
                val primitive = first?.value as? JsonPrimitive
                val name = primitive?.takeIf { it.isString }?.content
                require(primitive != null &&
                    ((name != null && name !in reservedEvents) ||
                        (!primitive.isString && primitive.content.toDoubleOrNull() != null))) {
                    "EVENT payload must start with a non-reserved event name"
                }
            }
            PacketType.ACK, PacketType.BINARY_ACK -> require(data is SocketValue.Array) {
                "ACK payload must be an array"
            }
            PacketType.CONNECT_ERROR -> {
                val primitive = (data as? SocketValue.Json)?.value as? JsonPrimitive
                require(data is SocketValue.Object || primitive?.isString == true) {
                    "CONNECT_ERROR payload must be an object or string"
                }
            }
        }
    }
}
