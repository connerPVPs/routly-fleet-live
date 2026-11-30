// fleet/master-coordinator.mjs — pure-node load balancer across node gateways.
// Run on one machine:   NODES="http://ip1:8787,http://ip2:8787,..." PORT=9000 node master-coordinator.mjs
// No deps. Health-checks every 30s, routes around dead nodes.

import http from "node:http";

const NODES = (process.env.NODES || "").split(",").map((s) => s.trim().replace(/\/+$/, "")).filter(Boolean);
const PORT = Number(process.env.PORT || 9000);
const HEALTH_EVERY = Number(process.env.HEALTH_EVERY || 30);

if (!NODES.length) {
  console.error("NODES env required (comma-separated node gateway URLs)");
  process.exit(1);
}

let rr = 0;
const healthy = new Map(NODES.map((n) => [n, true]));

setInterval(() => {
  for (const n of NODES) {
    fetch(n + "/health", { signal: AbortSignal.timeout(4000) })
      .then((r) => healthy.set(n, r.ok))
      .catch(() => healthy.set(n, false));
  }
}, HEALTH_EVERY * 1000).unref();

function pick() {
  const live = NODES.filter((n) => healthy.get(n));
  if (!live.length) throw new Error("no healthy nodes");
  return live[rr++ % live.length];
}

http.createServer(async (req, res) => {
  const chunks = [];
  for await (const c of req) chunks.push(c);
  const body = Buffer.concat(chunks);
  const target = pick();
  try {
    const upstream = await fetch(target + req.url, {
      method: req.method,
      headers: {
        "Content-Type": "application/json",
        ...(req.headers.authorization ? { Authorization: req.headers.authorization } : {}),
      },
      body: req.method === "GET" || req.method === "HEAD" ? undefined : body,
      signal: AbortSignal.timeout(360000),
    });
    res.writeHead(upstream.status, Object.fromEntries(upstream.headers));
    const reader = upstream.body.getReader();
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      res.write(value);
    }
    res.end();
  } catch (e) {
    res.writeHead(502, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ error: { message: String(e), node: target } }));
  }
}).listen(PORT, "0.0.0.0", () => {
  console.log(`master coordinator on :${PORT} → ${NODES.length} nodes`);
});
