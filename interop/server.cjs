const http = require("node:http");
const { Server } = require("socket.io");

const server = http.createServer();
const io = new Server(server, {
  connectionStateRecovery: { maxDisconnectionDuration: 120_000 },
});

io.on("connection", (socket) => {
  if (process.env.DEBUG_SOCKET_INTEROP) console.error("connected", socket.id);
  socket.conn.on("upgrade", (transport) => {
    if (process.env.DEBUG_SOCKET_INTEROP) console.error("upgraded", transport.name);
  });
  socket.on("transport", (acknowledge) => acknowledge(socket.conn.transport.name));
  socket.on("engineId", (acknowledge) => acknowledge(socket.conn.id));
  socket.on("echo", (value, acknowledge) => {
    if (process.env.DEBUG_SOCKET_INTEROP) console.error("echo", value);
    acknowledge(value);
  });
  socket.on("binary", (value, acknowledge) => {
    if (process.env.DEBUG_SOCKET_INTEROP) console.error("binary", value);
    acknowledge(value);
  });
  socket.emit("welcome", "hello from JavaScript");
});

// Cases adapted from socket.io-client/test/socket.ts and the Java SocketTest.
const parity = io.of("/parity");
parity.on("connection", (socket) => {
  const receivedSequence = [];
  socket.on("engineId", (acknowledge) => acknowledge(socket.conn.id));
  socket.on("handshake", (acknowledge) => acknowledge({
    query: socket.handshake.query,
    auth: socket.handshake.auth,
  }));
  socket.on("sequence", (value, acknowledge) => {
    receivedSequence.push(value);
    acknowledge(receivedSequence.length);
  });
  socket.on("requestServerAck", () => {
    socket.emit("needsAck", "question", (value) => socket.emit("replySeen", value));
  });
});

io.of("/denied").use((_socket, next) => {
  const error = new Error("auth failed");
  error.data = { code: 403, reason: "denied" };
  next(error);
});

server.listen(0, "127.0.0.1", () => {
  process.stdout.write(`${server.address().port}\n`);
});

process.on("SIGTERM", () => io.close(() => server.close()));
