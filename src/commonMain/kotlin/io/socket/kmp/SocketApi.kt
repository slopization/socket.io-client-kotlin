package io.socket.kmp

import io.ktor.client.HttpClient
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.serialization.json.JsonElement
import kotlinx.serialization.json.JsonObject
import kotlin.time.Duration
import kotlin.time.Duration.Companion.seconds

/** Creates a client without opening a connection. Sockets created by this client share Engine.IO. */
public fun socketIoClient(
    endpoint: String,
    scope: CoroutineScope,
    options: ClientOptions = ClientOptions(),
): SocketIoClient = SocketIoClientImpl(endpoint, scope, options, null)

/** Supplies a configured Ktor client for custom engines, TLS, proxies, or test transports. */
public fun socketIoClient(
    endpoint: String,
    scope: CoroutineScope,
    httpClient: HttpClient,
    options: ClientOptions = ClientOptions(),
): SocketIoClient = SocketIoClientImpl(endpoint, scope, options, httpClient)

public interface SocketIoClient {
    public fun socket(namespace: String = "/", options: NamespaceOptions = NamespaceOptions()): Socket
    public suspend fun close()
}

public enum class Transport { Polling, WebSocket }

public data class ClientOptions(
    val enginePath: String = "/socket.io/",
    val transports: List<Transport> = listOf(Transport.Polling, Transport.WebSocket),
    val upgrade: Boolean = true,
    val query: Map<String, String> = emptyMap(),
    val connectTimeout: Duration = 20.seconds,
    val reconnection: ReconnectionPolicy? = ReconnectionPolicy(),
    /**
     * Maximum binary attachments accepted in one Socket.IO packet. The default matches
     * socket.io-client; set a higher value when interoperating with Java clients that send more.
     */
    val maxBinaryAttachments: Int = 10,
    /** Try WebSocket first after a previous WebSocket connection or upgrade succeeded. */
    val rememberUpgrade: Boolean = false,
    /** Socket.IO packet codec. A new decoder is created for each Engine.IO connection. */
    val parser: SocketIoParser = DefaultSocketIoParser,
    /**
     * Receives exceptions thrown by event, outgoing, and lifecycle listeners. A failing listener
     * never affects other listeners or the connection; without this hook its exception is dropped.
     */
    val onListenerError: ((Throwable) -> Unit)? = null,
) {
    init {
        require(maxBinaryAttachments > 0) { "maxBinaryAttachments must be positive" }
    }
}

public data class ReconnectionPolicy(
    val maxAttempts: Int? = null,
    val initialDelay: Duration = 1.seconds,
    val maxDelay: Duration = 5.seconds,
    val jitter: Double = 0.5,
)

public data class NamespaceOptions(
    val auth: (suspend () -> JsonObject)? = null,
    val maxBufferedEvents: Int = 1024,
)

public sealed interface SocketValue {
    public data class Json(val value: JsonElement) : SocketValue
    public data class Array(val values: List<SocketValue>) : SocketValue
    public data class Object(val values: Map<String, SocketValue>) : SocketValue
    public class Binary(bytes: ByteArray) : SocketValue {
        public val bytes: ByteArray = bytes.copyOf()
        override fun equals(other: Any?): Boolean = other is Binary && bytes.contentEquals(other.bytes)
        override fun hashCode(): Int = bytes.contentHashCode()
        override fun toString(): String = "Binary(${bytes.size} bytes)"
    }
}

public data class Connection(
    val id: String,
    val generation: Long,
    val recovered: Boolean,
)

public sealed interface SocketState {
    public data object Disconnected : SocketState
    public data object Connecting : SocketState
    public data class Connected(val connection: Connection) : SocketState
    public data class Reconnecting(val attempt: Int) : SocketState
    public data class Failed(val error: Throwable) : SocketState
    public data object Closed : SocketState
}

public sealed interface LifecycleEvent {
    public data class Connected(val connection: Connection) : LifecycleEvent
    public data class Disconnected(val reason: String) : LifecycleEvent
    public data class ConnectFailed(val error: Throwable) : LifecycleEvent
    public data class ReconnectAttempt(val attempt: Int) : LifecycleEvent
}

public interface Subscription {
    public fun dispose()
}

public data class IncomingEvent(
    val name: String,
    val args: List<SocketValue>,
    val ack: IncomingAck?,
)

/** An outgoing event when it is handed to the transport, including buffered sends and retries. */
public data class OutgoingEvent(
    val name: String,
    val args: List<SocketValue>,
)

public interface IncomingAck {
    public suspend fun reply(args: List<SocketValue> = emptyList()): AckReplyResult
}

public enum class AckReplyResult { AcceptedForWrite, AlreadyReplied, ConnectionEnded }
public enum class EmitResult { AcceptedForWrite, BufferedUntilConnected }
public enum class VolatileResult { AcceptedForWrite, Dropped }

public data class AckOptions(
    val attemptTimeout: Duration = 10.seconds,
    val totalTimeout: Duration = 30.seconds,
    val maxRetries: Int = 0,
)

public interface Socket {
    public val state: StateFlow<SocketState>
    public suspend fun connect(): Connection
    public suspend fun disconnect()
    public fun on(name: String, listener: (IncomingEvent) -> Unit): Subscription
    public fun onAny(listener: (IncomingEvent) -> Unit): Subscription
    public fun onAnyOutgoing(listener: (OutgoingEvent) -> Unit): Subscription
    public fun onLifecycle(listener: (LifecycleEvent) -> Unit): Subscription
    /**
     * A Flow of incoming [name] events. Events are buffered up to [bufferCapacity] for a slow
     * collector; if the buffer overflows, the flow fails with [SocketIoException] instead of
     * silently dropping events.
     */
    public fun events(name: String, bufferCapacity: Int = 64): Flow<IncomingEvent>
    public suspend fun emit(name: String, args: List<SocketValue> = emptyList()): EmitResult
    public suspend fun emitVolatile(name: String, args: List<SocketValue> = emptyList()): VolatileResult
    public suspend fun emitWithAck(
        name: String,
        args: List<SocketValue> = emptyList(),
        options: AckOptions = AckOptions(),
    ): List<SocketValue>
}

public open class SocketIoException(message: String, cause: Throwable? = null) : Exception(message, cause)
/** Every attempt of [Socket.emitWithAck] ended without an acknowledgement. */
public class AckTimeoutException(message: String) : SocketIoException(message)
public class BufferFullException(namespace: String) : SocketIoException("Outgoing event buffer is full for $namespace")
public class ConnectionRejectedException(
    message: String,
    public val data: SocketValue? = null,
) : SocketIoException(message)
