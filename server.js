
"use strict";

const http = require("http");
const net = require("net");
const { WebSocketServer } = require("ws");

const PORT = parseInt(process.env.PORT || "8080", 10);
const TOKEN = (process.env.RELAY_TOKEN || "").trim();

const server = http.createServer((req, res) => {
  // Простой ответ для проверки: открой адрес сервиса в браузере —
  // увидишь "relay up". Это же Render использует как проверку жизни.
  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
  res.end("relay up");
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 4 * 1024 * 1024 });

server.on("upgrade", (req, socket, head) => {
  let url;
  try {
    url = new URL(req.url, "http://relay.local");
  } catch (_) {
    reject(socket, 400, "Bad Request");
    return;
  }

  if (url.pathname !== "/connect") {
    reject(socket, 404, "Not Found");
    return;
  }

  if (TOKEN && url.searchParams.get("token") !== TOKEN) {
    reject(socket, 403, "Forbidden");
    return;
  }

  const target = url.searchParams.get("target") || "";
  const m = target.match(/^([A-Za-z0-9.\-]+):(\d{1,5})$/);
  if (!m) {
    reject(socket, 400, "Bad Request: expect target=host:port");
    return;
  }
  const port = parseInt(m[2], 10);
  if (port < 1 || port > 65535) {
    reject(socket, 400, "Bad Request: bad port");
    return;
  }

  wss.handleUpgrade(req, socket, head, (ws) => handleConn(ws, m[1], port));
});

function reject(socket, code, text) {
  try {
    socket.write(
      `HTTP/1.1 ${code} ${text}\r\nContent-Type: text/plain\r\nContent-Length: ${text.length}\r\nConnection: close\r\n\r\n${text}`
    );
  } catch (_) {}
  socket.destroy();
}

function handleConn(ws, host, port) {
  const tcp = net.connect({ host, port });
  tcp.setNoDelay(true);

  tcp.on("connect", () => {
    // соединение с целевым сервером установлено — теперь гоняем байты
  });

  ws.on("message", (data) => {
    // бинарные кадры приходят как Buffer — пишем их в TCP как есть
    if (!tcp.destroyed) tcp.write(data);
  });

  tcp.on("data", (chunk) => {
    if (ws.readyState === ws.OPEN) ws.send(chunk);
  });

  tcp.on("close", () => {
    try {
      ws.close(1000, "tcp closed");
    } catch (_) {}
  });

  tcp.on("error", () => {
    try {
      ws.close(1011, "connect failed");
    } catch (_) {}
  });

  ws.on("close", () => tcp.destroy());
  ws.on("error", () => tcp.destroy());
}

server.listen(PORT, "0.0.0.0", () => {
  console.log("relay listening on port " + PORT + (TOKEN ? " (token on)" : " (no token)"));
});
