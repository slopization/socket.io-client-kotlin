# Socket.IO client for Kotlin Multiplatform

An early Kotlin-first Socket.IO client for JVM, JavaScript, WasmJs, and iOS. It speaks Socket.IO protocol revision 5 over Engine.IO v4. Construction is inert; `connect()` waits for the namespace handshake.

```kotlin
val client = socketIoClient("https://example.com", scope)
val chat = client.socket("/chat", NamespaceOptions(auth = {
    buildJsonObject { put("token", accessToken()) }
}))

val subscription = chat.on("message") { event ->
    println(event.args)
}
val connection = chat.connect()
println("socket id=${connection.id}, recovered=${connection.recovered}")

chat.emit("message", listOf(SocketValue.Json(JsonPrimitive("hello"))))
val reply = chat.emitWithAck("request", listOf(SocketValue.Json(JsonPrimitive(1))))

subscription.dispose()
client.close()
```

Import `io.socket.kmp.*` and `kotlinx.serialization.json.*` for this example. Keep the supplied `CoroutineScope` alive while using the client. `SocketIoClient.close()` closes its Engine.IO connection and its internally created Ktor `HttpClient`. The overload accepting a configured `HttpClient` leaves that client under the caller's ownership; install Ktor's `WebSockets` plugin on it.

## Behavior

- Namespace sockets from one client share an Engine.IO connection. The default starts with HTTP long polling and probes a WebSocket upgrade. Either transport can be selected alone.
- `SocketValue` supports JSON primitives and objects, nested arrays and objects, and binary attachments. Binary input is copied.
- Ordinary emits buffer while disconnected, up to `NamespaceOptions.maxBufferedEvents`. `emitVolatile` drops events when the namespace or transport cannot write. An accepted write does not prove server delivery.
- Incoming events expose a once-only, connection-bound `ack`. `emitWithAck` has attempt and total timeouts; retries require `maxRetries > 0` and can cause duplicate server effects. ACK calls are serialized in call order, while ordinary emits can proceed independently.
- Authentication is evaluated for every namespace handshake. If the server enables connection state recovery, the client saves its private session ID and last event offset and reports the outcome in `Connection.recovered`. Recovery is best effort and depends on the server's retention window and adapter.
- `Socket.state` holds the current state; `onLifecycle` reports transitions. `events(name)` offers a Flow view. Dispose listener subscriptions when they are no longer needed.

This is an initial implementation of the proposed Kotlin surface, not an alias for every Java or JavaScript option. In particular, browser credentials and cross-origin behavior depend on the selected Ktor engine and server configuration. No live browser or iOS device interoperability run has been performed yet.

## Build and verification

```sh
./gradlew jvmTest jsNodeTest wasmJsNodeTest \
  compileKotlinIosArm64 compileKotlinIosSimulatorArm64
```

`wasmJsNodeTest` executes the common tests as WebAssembly in Node; it does not exercise a browser network stack.

For an optional live JVM interoperability test against Socket.IO 4.8.3:

```sh
cd interop && npm install && npm start
# In a second terminal, using the port printed by the server:
SOCKET_IO_TEST_URL=http://127.0.0.1:PORT ./gradlew jvmTest
```

Run the Gradle command from the repository root. The live tests cover polling with WebSocket upgrade, direct WebSocket, JSON and binary ACKs, namespace multiplexing, encoded query parameters, auth, middleware rejection, and buffered event order. Common tests also include wire fixtures adapted from the Java and JavaScript parser suites and recovery packets replayed before CONNECT.

## Migrated protocol tests

| Source tests | Kotlin tests |
| --- | --- |
| Java `parser/ParserTest.java`, `parser/ByteArrayTest.java` | `JavaProtocolParityTest`: text headers, namespace and ACK IDs, binary attachment order, nested values, nulls, and decoder reset |
| Java `client/SocketTest.java` | `ClientProtocolParityTest`: auth, middleware rejection, and buffered ACK order |
| JavaScript `socket.io-parser/test/parser.js`, `buffer.js`, `arraybuffer.js` | `JsProtocolParityTest`: protocol v5 wire fixtures, nested binary ACKs, invalid payloads and placeholders, and decoder reset |
| JavaScript `socket.io-client/test/socket.ts`, `connection-state-recovery.ts` | `SocketRuntimeTest` and `ClientProtocolParityTest`: ACK retry, volatile emits, namespace multiplexing, and replay before recovered CONNECT |

Java's three binary-event fixtures without an event name were adapted by prepending `"event"`, which the current JavaScript protocol parser requires. JavaScript-only object behaviors such as `toJSON()`, custom revivers, cyclic objects, Blob, and typed-array variants are outside the `SocketValue` model; their binary byte behavior is covered through `SocketValue.Binary`. Transport-level errors and browser network interoperability are not yet represented by equivalent cross-platform tests.
