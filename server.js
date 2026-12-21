"use strict";

const http = require("http");
const https = require("https");
const net = require("net");
const tls = require("tls");
const { WebSocketServer } = require("ws");

const PORT = parseInt(process.env.PORT || "8080", 10);
const TOKEN = (process.env.RELAY_TOKEN || "").trim();
const UPSTREAM_HOST = normalizeHost(process.env.UPSTREAM_HOST || "");
const UPSTREAM_PORT = parseInt(process.env.UPSTREAM_PORT || "443", 10);

const SUB_PATH_RE = /^\/sub\/([A-Za-z0-9_-]{8,128})(\/(?:routing|routing-ads|routing-games|routing-games-ads|routing-whitelist|routing-whitelist-ads)\.json|\/routing-pref)?$/;
const WS_PATH_RE = /^\/ws\/[A-Za-z0-9/_-]{8,128}$/;
const MAX_PREF_BODY_BYTES = 4096;

const FORWARDED_SUB_HEADERS = [
  "content-type",
  "profile-title",
  "profile-update-interval",
  "subscription-userinfo",
  "support-url",
  "profile-web-page-url",
  "announce",
  "content-disposition",
  "x-hwid-active",
  "x-hwid-limit",
  "x-hwid-max-devices-reached",
  "autorouting",
  "routing",
  "routing-enable",
  "routing-update-interval",
  "subscription-ping-onopen-enabled",
  "subscriptions-sort-type",
  "ping-type",
  "check-url-via-proxy",
  "access-control-allow-origin",
  "access-control-allow-methods",
  "access-control-allow-headers",
  "access-control-max-age",
  "vary",
];

const FORWARDED_REQ_HEADERS = [
  "x-hwid",
  "x-device-model",
  "x-device-os",
  "x-ver-os",
  "x-device-locale",
  "x-live-poll",
  "origin",
  "content-type",
];

function normalizeHost(raw) {
  const s = raw.trim().replace(/^https?:\/\//i, "").replace(/\/.*$/, "").replace(/:\d+$/, "");
  return /^[A-Za-z0-9.-]+$/.test(s) ? s : "";
}

function sendText(res, code, text) {
  res.writeHead(code, { "Content-Type": "text/plain; charset=utf-8" });
  res.end(text);
}

function readLimitedBody(req, limitBytes) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    req.on("data", (chunk) => {
      total += chunk.length;
      if (total > limitBytes) {
        reject(Object.assign(new Error("Payload Too Large"), { statusCode: 413 }));
        req.destroy();
        return;
      }
      chunks.push(chunk);
    });
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

async function proxySubscription(req, res, targetPath, isJsonProfile) {
  const clientIp = (req.headers["x-forwarded-for"] || req.socket.remoteAddress || "").split(",")[0].trim();
  const outReqHeaders = {
    Host: UPSTREAM_HOST,
    "User-Agent": req.headers["user-agent"] || "relaymyA/1.3",
    Accept: req.headers["accept"] || "*/*",
    "X-Via-Relay": "1",
  };
  if (clientIp) {
    outReqHeaders["X-Forwarded-For"] = clientIp;
    outReqHeaders["X-Real-IP"] = clientIp;
  }
  for (const h of FORWARDED_REQ_HEADERS) {
    if (req.headers[h] !== undefined) {
      outReqHeaders[h] = req.headers[h];
    }
  }

  let bodyBuf = null;
  if (req.method === "POST") {
    try {
      bodyBuf = await readLimitedBody(req, MAX_PREF_BODY_BYTES);
      outReqHeaders["Content-Length"] = String(bodyBuf.length);
    } catch (err) {
      sendText(res, err.statusCode || 400, err.statusCode === 413 ? "Payload Too Large" : "Bad Request");
      return;
    }
  }

  const opts = {
    hostname: UPSTREAM_HOST,
    port: UPSTREAM_PORT,
    path: targetPath,
    method: req.method,
    timeout: 15000,
    headers: outReqHeaders,
  };

  const upstreamReq = https.request(opts, (upstreamRes) => {
    const outHeaders = {
      "Cache-Control": isJsonProfile && upstreamRes.headers["cache-control"]
        ? upstreamRes.headers["cache-control"]
        : "no-store",
    };
    for (const h of FORWARDED_SUB_HEADERS) {
      if (upstreamRes.headers[h] !== undefined) {
        outHeaders[h] = upstreamRes.headers[h];
      }
    }
    res.writeHead(upstreamRes.statusCode || 502, outHeaders);
    if (req.method === "HEAD") {
      upstreamRes.resume();
      res.end();
      return;
    }
    upstreamRes.pipe(res);
  });

  upstreamReq.on("timeout", () => {
    upstreamReq.destroy(new Error("upstream timeout"));
  });

  upstreamReq.on("error", () => {
    if (!res.headersSent) {
      sendText(res, 502, "Bad Gateway");
    } else {
      res.end();
    }
  });

  if (bodyBuf && bodyBuf.length > 0) {
    upstreamReq.write(bodyBuf);
  }
  upstreamReq.end();
}

const server = http.createServer((req, res) => {
  let url;
  try {
    url = new URL(req.url, "http://relay.local");
  } catch (_) {
    sendText(res, 400, "Bad Request");
    return;
  }

  const match = UPSTREAM_HOST ? SUB_PATH_RE.exec(url.pathname) : null;
  if (match) {
    const suffix = match[2] || "";
    const isPref = suffix === "/routing-pref";
    const isJsonProfile = suffix.endsWith(".json");
    const allowed = isPref
      ? req.method === "GET" || req.method === "POST" || req.method === "OPTIONS"
      : req.method === "GET" || req.method === "HEAD";
    if (!allowed) {
      sendText(res, 405, "Method Not Allowed");
      return;
    }
    proxySubscription(req, res, url.pathname + url.search, isJsonProfile);
    return;
  }

  // Health check / default response
  sendText(res, 200, "relay up");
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

  // Encrypted TLS WebSocket passthrough to UPSTREAM_HOST (/ws/<secret>)
  if (UPSTREAM_HOST && WS_PATH_RE.test(url.pathname)) {
    proxyTlsWebSocket(req, socket, head, url.pathname + url.search);
    return;
  }

  // Legacy WebSocket-to-TCP relay (/connect?target=host:port)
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

function proxyTlsWebSocket(req, socket, head, targetPath) {
  socket.setNoDelay(true);
  const upstream = tls.connect({
    host: UPSTREAM_HOST,
    port: UPSTREAM_PORT,
    servername: UPSTREAM_HOST,
    ALPNProtocols: ["http/1.1"],
    timeout: 15000,
  });
  upstream.setNoDelay(true);

  let connected = false;
  const cleanup = () => {
    if (!upstream.destroyed) upstream.destroy();
    if (!socket.destroyed) socket.destroy();
  };

  upstream.on("secureConnect", () => {
    connected = true;
    upstream.setTimeout(0);
    const lines = [
      `GET ${targetPath} HTTP/1.1`,
      `Host: ${UPSTREAM_HOST}`,
      "Connection: Upgrade",
      "Upgrade: websocket",
    ];
    for (const h of [
      "sec-websocket-key",
      "sec-websocket-version",
      "sec-websocket-protocol",
      "sec-websocket-extensions",
      "user-agent",
    ]) {
      if (req.headers[h]) lines.push(`${h}: ${req.headers[h]}`);
    }
    lines.push("", "");
    upstream.write(lines.join("\r\n"));
    if (head && head.length > 0) upstream.write(head);
    upstream.pipe(socket);
    socket.pipe(upstream);
  });

  upstream.on("timeout", () => {
    if (!connected) reject(socket, 504, "Gateway Timeout");
    cleanup();
  });

  upstream.on("error", () => {
    if (!connected) reject(socket, 502, "Bad Gateway");
    cleanup();
  });

  socket.on("error", cleanup);
  socket.on("close", cleanup);
  upstream.on("close", cleanup);
}

function handleConn(ws, host, port) {
  const tcp = net.connect({ host, port });
  tcp.setNoDelay(true);

  ws.on("message", (data) => {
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
  console.log(
    "relay listening on port " +
      PORT +
      (TOKEN ? " (token on)" : " (no token)") +
      (UPSTREAM_HOST ? " (upstream enabled)" : " (upstream off)")
  );
});
