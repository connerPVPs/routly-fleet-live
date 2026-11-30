import http from "node:http";

const PORT = Number(process.env.PORT || 4001);
const UPSTREAM = new URL(process.env.UPSTREAM || "http://bore.pub:20003");
const UPSTREAM_PORT = Number(UPSTREAM.port || 80);

const server = http.createServer((req, res) => {
  const headers = { ...req.headers, host: UPSTREAM.host };
  headers["x-forwarded-host"] = req.headers.host || "";
  headers["x-forwarded-proto"] = "https";

  const upstream = http.request(
    {
      hostname: UPSTREAM.hostname,
      port: UPSTREAM_PORT,
      path: req.url,
      method: req.method,
      headers,
    },
    (up) => {
      res.writeHead(up.statusCode || 502, up.headers);
      if (res.flushHeaders) res.flushHeaders();
      up.pipe(res);
    },
  );

  upstream.on("error", (err) => {
    if (!res.headersSent) {
      res.writeHead(502, { "content-type": "application/json; charset=utf-8" });
    }
    if (!res.writableEnded) {
      res.end(JSON.stringify({ error: { message: "fleet upstream unavailable", detail: String(err).slice(0, 120) } }));
    }
  });

  req.on("error", () => upstream.destroy());
  req.pipe(upstream);
});

server.keepAliveTimeout = 65000;
server.headersTimeout = 70000;
server.listen(PORT, "0.0.0.0", () => {
  console.log(`instabox fleet proxy on :${PORT} -> ${UPSTREAM.href}`);
});
