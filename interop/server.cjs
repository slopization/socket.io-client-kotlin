const http = require("node:http");
const { Server } = require("socket.io");

// The defaults keep the original JVM interop workflow isolated and ephemeral.
// Use SOCKET_IO_HOST=0.0.0.0 SOCKET_IO_PORT=3000 for an emulator or LAN browser.
const host = process.env.SOCKET_IO_HOST || process.env.HOST || "127.0.0.1";
const rawPort = process.env.SOCKET_IO_PORT || process.env.PORT || "0";
const parsedPort = Number.parseInt(rawPort, 10);
const port = Number.isInteger(parsedPort) && parsedPort >= 0 ? parsedPort : 0;
const corsOrigin = process.env.SOCKET_IO_CORS_ORIGIN || "*";
const debug = Boolean(process.env.DEBUG_SOCKET_INTEROP);
const eventLog = [];
const maxEventLogEntries = 200;
const maxControlBodyBytes = 64 * 1024;

function log(message, details = {}) {
  const entry = { at: new Date().toISOString(), message, ...details };
  eventLog.push(entry);
  if (eventLog.length > maxEventLogEntries) eventLog.shift();
  if (debug) console.error(JSON.stringify(entry));
}

function preview(value) {
  if (Buffer.isBuffer(value)) return { type: "Buffer", bytes: value.length, hex: value.toString("hex") };
  if (value instanceof Uint8Array) return { type: "Uint8Array", bytes: value.byteLength };
  if (value === undefined) return null;
  try { return JSON.parse(JSON.stringify(value)); } catch { return String(value); }
}

function socketInfo(socket) {
  return { id: socket.id, namespace: socket.nsp.name, engineId: socket.conn.id,
    transport: socket.conn.transport.name, recovered: socket.recovered };
}

function writeJson(response, status, value) {
  response.writeHead(status, {
    "content-type": "application/json; charset=utf-8",
    "access-control-allow-origin": corsOrigin,
    "access-control-allow-methods": "GET, POST, OPTIONS",
    "access-control-allow-headers": "content-type",
    "cache-control": "no-store",
  });
  response.end(JSON.stringify(value));
}

function writeHtml(response) {
  response.writeHead(200, { "content-type": "text/html; charset=utf-8", "cache-control": "no-store" });
  response.end(`<!doctype html><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Socket.IO Kotlin interop</title><style>body{font:16px system-ui;margin:2rem;max-width:56rem}label,input,select,button{font:inherit;margin:.2rem}#log{white-space:pre-wrap;background:#111;color:#ddd;padding:1rem;border-radius:.4rem;min-height:16rem}fieldset{margin-bottom:1rem}</style>
<h1>Socket.IO Kotlin interop</h1><fieldset><label>Namespace <input id="namespace" value="/"></label><label>Transport <select id="transport"><option value="websocket">WebSocket</option><option value="polling">Polling then WebSocket</option></select></label><button id="connect">Connect</button><button id="disconnect" disabled>Disconnect</button></fieldset><fieldset><button id="echo" disabled>ACK echo</button><button id="binary" disabled>ACK binary</button><button id="serverAck" disabled>Ask client to ACK</button><button id="health">Refresh health</button></fieldset><pre id="log" aria-live="polite"></pre><script src="/socket.io/socket.io.js"></script><script>
let socket;const out=document.querySelector('#log');const log=(...v)=>{out.textContent+=v.map(v=>typeof v==='string'?v:JSON.stringify(v)).join(' ')+'\\n';out.scrollTop=out.scrollHeight};const enabled=value=>['echo','binary','serverAck','disconnect'].forEach(id=>document.querySelector('#'+id).disabled=!value);document.querySelector('#connect').onclick=()=>{socket?.close();const namespace=document.querySelector('#namespace').value||'/';const transport=document.querySelector('#transport').value;socket=io(namespace,{transports:transport==='websocket'?['websocket']:['polling','websocket']});socket.onAny((event,...args)=>log('<',event,args));socket.on('needsAck',(question,acknowledge)=>{log('< needsAck',question);acknowledge('browser answer')});socket.on('connect',()=>{log('connected',{id:socket.id,transport:socket.io.engine.transport.name,recovered:socket.recovered});enabled(true)});socket.on('disconnect',reason=>{log('disconnected',reason);enabled(false)});socket.on('connect_error',error=>log('connect_error',{message:error.message,data:error.data}))};document.querySelector('#disconnect').onclick=()=>socket?.disconnect();document.querySelector('#echo').onclick=()=>socket.timeout(3000).emit('echo','browser 한글 🧪',(error,value)=>log('echo ACK',{error:error?.message,value}));document.querySelector('#binary').onclick=()=>socket.timeout(3000).emit('binary',new Uint8Array([0,1,2,127,255]),(error,value)=>log('binary ACK',{error:error?.message,bytes:value?.byteLength}));document.querySelector('#serverAck').onclick=()=>socket.emit('requestServerAck');document.querySelector('#health').onclick=async()=>log('health',await(await fetch('/health')).json());
</script>`);
}

function readJson(request) {
  return new Promise((resolve, reject) => {
    let size = 0; let body = "";
    request.setEncoding("utf8");
    request.on("data", (chunk) => {
      size += Buffer.byteLength(chunk);
      if (size > maxControlBodyBytes) { reject(new Error("request body exceeds 64 KiB")); request.destroy(); return; }
      body += chunk;
    });
    request.on("end", () => { if (!body) return resolve({}); try { resolve(JSON.parse(body)); } catch { reject(new Error("request body must be JSON")); } });
    request.on("error", reject);
  });
}

const server = http.createServer(async (request, response) => {
  const url = new URL(request.url, `http://${request.headers.host || "localhost"}`);
  if (request.method === "OPTIONS") return writeJson(response, 204, {});
  if (request.method === "GET" && url.pathname === "/") return writeHtml(response);
  if (request.method === "GET" && url.pathname === "/health") return writeJson(response, 200, { ok: true, host, port: server.address()?.port, corsOrigin, connections: allSockets().map(socketInfo), eventLogEntries: eventLog.length });
  if (request.method === "GET" && url.pathname === "/control/events") return writeJson(response, 200, { events: eventLog });
  if (request.method === "POST" && url.pathname === "/control/reset") { eventLog.length = 0; return writeJson(response, 200, { ok: true }); }
  if (request.method === "POST" && url.pathname === "/control") {
    try { return writeJson(response, 200, runControl(await readJson(request))); }
    catch (error) { return writeJson(response, 400, { ok: false, error: error.message }); }
  }
  writeJson(response, 404, { ok: false, error: "not found" });
});

const io = new Server(server, {
  cors: { origin: corsOrigin, methods: ["GET", "POST"] },
  connectionStateRecovery: { maxDisconnectionDuration: 120_000 },
});
const transportHistoryByEngineId = new Map();

// Engine.IO begins polling and can upgrade before the Socket.IO namespace CONNECT
// reaches its handler, so history is captured at the Engine.IO boundary.
io.engine.on("connection", (engineSocket) => {
  const history = [engineSocket.transport.name];
  transportHistoryByEngineId.set(engineSocket.id, history);
  engineSocket.on("upgrade", (transport) => {
    history.push(transport.name);
    log("engine.upgraded", { engineId: engineSocket.id, transport: transport.name });
  });
  engineSocket.once("close", () => transportHistoryByEngineId.delete(engineSocket.id));
});

function allSockets(namespace) {
  if (namespace) return [...io.of(namespace).sockets.values()];
  return [...io.of("/").sockets.values(), ...io.of("/parity").sockets.values()];
}

function selectedSockets(command) {
  const namespace = command.namespace || "/";
  if (!["/", "/parity"].includes(namespace)) throw new Error("namespace must be / or /parity");
  const sockets = allSockets(namespace);
  if (!command.socketId) return sockets;
  const socket = sockets.find((candidate) => candidate.id === command.socketId);
  if (!socket) throw new Error(`socket not found: ${command.socketId}`);
  return [socket];
}

function runControl(command) {
  if (!command || typeof command !== "object" || Array.isArray(command)) throw new Error("control body must be an object");
  const action = command.action; const sockets = selectedSockets(command);
  if (action === "emit") {
    if (typeof command.event !== "string" || !command.event) throw new Error("emit requires a non-empty event");
    const args = Array.isArray(command.args) ? command.args : [];
    for (const socket of sockets) socket.emit(command.event, ...args);
    log("control.emit", { event: command.event, targets: sockets.map(socketInfo), args: args.map(preview) });
    return { ok: true, delivered: sockets.length };
  }
  if (action === "binary") {
    const bytes = Array.isArray(command.bytes) ? command.bytes : [0, 1, 2, 127, 255];
    if (!bytes.every((byte) => Number.isInteger(byte) && byte >= 0 && byte <= 255)) throw new Error("bytes must contain integers from 0 to 255");
    for (const socket of sockets) socket.emit(command.event || "binaryPayload", Buffer.from(bytes));
    log("control.binary", { targets: sockets.map(socketInfo), bytes });
    return { ok: true, delivered: sockets.length, bytes: bytes.length };
  }
  if (action === "delayedEmit") {
    if (typeof command.event !== "string" || !command.event) throw new Error("delayedEmit requires a non-empty event");
    const delayMs = Math.max(0, Math.min(Number(command.delayMs) || 0, 30_000)); const args = Array.isArray(command.args) ? command.args : [];
    setTimeout(() => { for (const socket of sockets) if (socket.connected) socket.emit(command.event, ...args); log("control.delayedEmit.fired", { event: command.event, targets: sockets.map(socketInfo), args: args.map(preview) }); }, delayMs).unref();
    log("control.delayedEmit.scheduled", { event: command.event, delayMs, targets: sockets.map(socketInfo) });
    return { ok: true, scheduled: sockets.length, delayMs };
  }
  if (action === "requestAck") {
    for (const socket of sockets) socket.emit("needsAck", command.question || "question", (value) => log("control.requestAck.reply", { socket: socketInfo(socket), value: preview(value) }));
    log("control.requestAck", { targets: sockets.map(socketInfo) });
    return { ok: true, delivered: sockets.length };
  }
  if (action === "disconnect") {
    const closeEngine = command.closeEngine !== false;
    for (const socket of sockets) socket.disconnect(closeEngine);
    log("control.disconnect", { closeEngine, targets: sockets.map(socketInfo) });
    return { ok: true, disconnected: sockets.length, closeEngine };
  }
  throw new Error("action must be emit, binary, delayedEmit, requestAck, or disconnect");
}

function reply(acknowledge, ...args) { if (typeof acknowledge === "function") acknowledge(...args); }

function registerCommonHandlers(socket) {
  const info = () => socketInfo(socket);
  const transportHistory = transportHistoryByEngineId.get(socket.conn.id) || [socket.conn.transport.name];
  log("connected", { socket: info(), handshake: { query: preview(socket.handshake.query), auth: preview(socket.handshake.auth) } });
  socket.on("disconnect", (reason) => log("disconnected", { socket: info(), reason }));
  socket.onAny((event, ...args) => log("client.event", { socket: info(), event, args: args.map(preview) }));
  socket.on("transport", (acknowledge) => reply(acknowledge, socket.conn.transport.name));
  socket.on("transportHistory", (acknowledge) => reply(acknowledge, transportHistory));
  socket.on("engineId", (acknowledge) => reply(acknowledge, socket.conn.id));
  socket.on("echo", (value, acknowledge) => reply(acknowledge, value));
  socket.on("binary", (value, acknowledge) => reply(acknowledge, value));
  socket.on("delayedEcho", (value, delayMs, acknowledge) => {
    if (typeof delayMs === "function") { acknowledge = delayMs; delayMs = 0; }
    setTimeout(() => reply(acknowledge, value), Math.max(0, Math.min(Number(delayMs) || 0, 30_000))).unref();
  });
  socket.on("noAck", () => log("noAck", { socket: info() }));
  // Deliberately close the Engine.IO transport so clients exercise their normal reconnect path.
  socket.on("forceDisconnect", (delayMs, acknowledge) => {
    if (typeof delayMs === "function") { acknowledge = delayMs; delayMs = 100; }
    const delay = Math.max(0, Math.min(Number(delayMs) || 100, 30_000));
    reply(acknowledge, { ok: true, delayMs: delay });
    log("forceDisconnect.scheduled", { socket: info(), delayMs: delay });
    setTimeout(() => {
      if (socket.conn.readyState !== "closed") socket.conn.close();
    }, delay).unref();
  });
  socket.on("join", (room, acknowledge) => { if (typeof room !== "string" || !room) return reply(acknowledge, { ok: false, error: "room must be a non-empty string" }); socket.join(room); reply(acknowledge, { ok: true, room }); });
  socket.on("leave", (room, acknowledge) => { socket.leave(room); reply(acknowledge, { ok: true, room }); });
  socket.on("roomBroadcast", (room, value, acknowledge) => { if (typeof room !== "string" || !room) return reply(acknowledge, { ok: false, error: "room must be a non-empty string" }); io.of(socket.nsp.name).to(room).emit("roomMessage", value); reply(acknowledge, { ok: true, room }); });
}

io.on("connection", (socket) => {
  registerCommonHandlers(socket);
  // Also expose the parity server-initiated ACK flow on the browser harness namespace.
  socket.on("requestServerAck", () => socket.emit("needsAck", "question", (value) => socket.emit("replySeen", value)));
  socket.emit("welcome", "hello from JavaScript");
});

// Cases adapted from socket.io-client/test/socket.ts and the Java SocketTest.
const parity = io.of("/parity");
parity.on("connection", (socket) => {
  registerCommonHandlers(socket);
  const receivedSequence = [];
  socket.on("handshake", (acknowledge) => reply(acknowledge, { query: socket.handshake.query, auth: socket.handshake.auth }));
  socket.on("sequence", (value, acknowledge) => { receivedSequence.push(value); reply(acknowledge, receivedSequence.length); });
  socket.on("requestServerAck", () => socket.emit("needsAck", "question", (value) => socket.emit("replySeen", value)));
});

io.of("/denied").use((_socket, next) => { const error = new Error("auth failed"); error.data = { code: 403, reason: "denied" }; next(error); });

server.listen(port, host, () => { process.stdout.write(`${server.address().port}\n`); log("listening", { host, port: server.address().port, corsOrigin }); });
function shutdown() { io.close(() => server.close()); }
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);
