# Live Socket.IO test server

Start the server from this directory:

```sh
npm install
npm start
```

It prints the selected port as its first stdout line, preserving the JVM test workflow. The default bind address is `127.0.0.1` and the default port is ephemeral. For a browser on another device or an Android emulator using a host-network address:

```sh
SOCKET_IO_HOST=0.0.0.0 SOCKET_IO_PORT=3000 npm start
```

`SOCKET_IO_CORS_ORIGIN` defaults to `*`, which permits Karma and local browser origins. Set it to a specific origin to exercise a browser CORS configuration.

## Browser check

Open `http://HOST:PORT/`. The page can make a polling-to-WebSocket connection or a WebSocket-only connection, check Unicode ACK echo, binary ACK echo, server-initiated ACK, disconnect/reconnect events, and `/health`.

## HTTP controls

`GET /health` reports current connections, transport, recovery state, selected port, and event-log size. `GET /control/events` returns the latest 200 lifecycle and application events. `POST /control/reset` clears that history.

`POST /control` accepts JSON. `namespace` defaults to `/` and can be `/parity`; `socketId` narrows the action to a connection.

```json
{ "action": "emit", "event": "notice", "args": [{ "id": 7 }] }
```

```json
{ "action": "binary", "event": "binaryPayload", "bytes": [0, 1, 2, 127, 255] }
```

```json
{ "action": "delayedEmit", "event": "notice", "args": ["later"], "delayMs": 500 }
```

`requestAck` emits `needsAck` and logs the reply. `disconnect` closes selected sockets; set `"closeEngine": false` to disconnect only the namespace.

## Socket scenarios

The existing JVM contract is unchanged: `/` provides `welcome`, `transport`, `engineId`, `echo`, and `binary`; `/parity` provides `handshake`, `sequence`, and `requestServerAck`; `/denied` rejects with `{ code: 403, reason: "denied" }`. The root namespace also accepts `requestServerAck` for the browser harness. `transportHistory` ACKs the sequence seen by one socket (for example `["polling", "websocket"]`).

Both `/` and `/parity` also provide `delayedEcho`, `noAck`, `forceDisconnect`, `join`, `leave`, and `roomBroadcast`. `forceDisconnect` ACKs its scheduled delay (100 ms by default) then closes the underlying Engine.IO connection, so a reconnecting Android client can assert its reconnect attempt and next connection generation. Room broadcasts arrive as `roomMessage`.
