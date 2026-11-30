import http from "node:http";
import https from "node:https";

const PORT = Number(process.env.PORT || 4001);
const CONFIG_URL = process.env.CONFIG_URL || "https://raw.githubusercontent.com/connerPVPs/routly-fleet-live/main/fleet-tunnel.json";
let upstream = new URL(process.env.UPSTREAM || "https://example.invalid");

async function refreshUpstream() {
  try {
    const url = `${CONFIG_URL}${CONFIG_URL.includes("?") ? "&" : "?"}t=${Date.now()}`;
    const r = await fetch(url, { cache: "no-store", signal: AbortSignal.timeout(8000) });
    if (!r.ok) return;
    const j = await r.json();
    if (!j.upstream) return;
    const next = new URL(j.upstream);
    if (next.href !== upstream.href) {
      upstream = next;
      console.log(`instabox upstream -> ${upstream.href}`);
    }
  } catch (e) {
    console.error(`upstream refresh failed: ${String(e).slice(0, 120)}`);
  }
}
refreshUpstream();
setInterval(refreshUpstream, 15000).unref();

const TUNNEL_TOKEN = process.env.TUNNEL_TOKEN || "ocfleet-2026-shared";

const server = http.createServer((req, res) => {
  if (req.method === "POST" && req.url === "/__fleet/upstream") {
    if (req.headers["x-fleet-token"] !== TUNNEL_TOKEN) {
      res.writeHead(403, { "content-type": "application/json; charset=utf-8" });
      res.end(JSON.stringify({ error: { message: "forbidden" } }));
      return;
    }
    let body = "";
    req.on("data", (chunk) => { body += chunk; if (body.length > 4096) req.destroy(); });
    req.on("end", () => {
      try {
        const next = new URL(JSON.parse(body).upstream);
        upstream = next;
        res.writeHead(200, { "content-type": "application/json; charset=utf-8" });
        res.end(JSON.stringify({ ok: true, upstream: upstream.href }));
        console.log(`instabox upstream -> ${upstream.href}`);
      } catch (e) {
        res.writeHead(400, { "content-type": "application/json; charset=utf-8" });
        res.end(JSON.stringify({ error: { message: String(e).slice(0, 120) } }));
      }
    });
    return;
  }

  const isHttps = upstream.protocol === "https:";
  const lib = isHttps ? https : http;
  const port = Number(upstream.port || (isHttps ? 443 : 80));
  const headers = { ...req.headers, host: upstream.host };
  headers["x-forwarded-host"] = req.headers.host || "";
  headers["x-forwarded-proto"] = "https";

  const target = lib.request(
    {
      hostname: upstream.hostname,
      port,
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

  target.on("error", (err) => {
    if (!res.headersSent) {
      res.writeHead(502, { "content-type": "application/json; charset=utf-8" });
    }
    if (!res.writableEnded) {
      res.end(JSON.stringify({ error: { message: "fleet upstream unavailable", detail: String(err).slice(0, 120) } }));
    }
  });

  req.on("error", () => target.destroy());
  req.pipe(target);
});

server.keepAliveTimeout = 65000;
server.headersTimeout = 70000;
server.listen(PORT, "0.0.0.0", () => {
  console.log(`instabox fleet proxy on :${PORT} -> ${upstream.href}`);
});
