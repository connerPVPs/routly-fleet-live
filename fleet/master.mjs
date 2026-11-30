// fleet/master.mjs — one machine: HTTP dashboard, node registry, round-robin
// /v1 proxy over all opencode node gateways, and a fixed-rate load generator.
//
// Listeners:
//   http://0.0.0.0:8443   → dashboard + /api/* + /v1/* (exposed via bore.pub tunnel)
//   http://127.0.0.1:8444 → workflow-internal: load generator target
//
// Env: MASTER_HTTP_PORT=8443 FLEET_TOKEN (defaults to the hardcoded shared token)

import http from "node:http";
import fs from "node:fs";
import os from "node:os";

const HTTP_PORT = Number(process.env.MASTER_HTTP_PORT || 8443);
const INTERNAL_PORT = Number(process.env.MASTER_INTERNAL_PORT || 8444);
// hardcoded shared fleet token (override-able by env, never a required secret)
const FLEET_TOKEN = process.env.FLEET_TOKEN || "ocfleet-2026-shared";
// key required to use the public model API (/v1/*). Empty = no auth (legacy).
const MODEL_API_KEY = process.env.MODEL_API_KEY || "";
// keep the generator from building an unbounded backlog when upstream slows
const LOAD_MAX_INFLIGHT = Number(process.env.OC_LOAD_MAX_INFLIGHT || 600);
// a node that has not produced response headers within this window is treated
// as stalled and the request is replayed on the next machine
const FIRST_BYTE_MS = Number(process.env.OC_FIRST_BYTE_MS || 30000);
// front proxies (e.g. the instabox HTTPS front) cut a request that has sent no
// response headers after ~20s; flush ours early so slow upstreams survive it
const EARLY_HEADERS_MS = Number(process.env.OC_EARLY_HEADERS_MS || 12000);
const PUBLIC_ERROR = "Service temporarily unavailable";
// absolute ceiling for a single upstream attempt (headers + streamed body)
const UPSTREAM_TOTAL_MS = Number(process.env.OC_UPSTREAM_TOTAL_MS || 330000);
// a node is drained this long before its 6h runner limit (default 5m margin)
const DRAIN_MARGIN_S = Number(process.env.OC_DRAIN_MARGIN_S || 300);
// GitHub Actions jobs die at 6h; stop routing well before that
const NODE_MAX_AGE_S = Number(process.env.OC_NODE_MAX_AGE_S || 20700);
const PUBLIC_URL_FILE = process.env.MASTER_URL_FILE || "/tmp/master_url";
const STARTED = Date.now();

// models exposed when no node is reachable (kept in sync with `opencode models`)
const FALLBACK_MODELS = [
  "big-pickle", "deepseek-v4.1-flash-free", "beam-free", "flint-40b-free",
  "hy4-flash-free", "iceman-free", "mimo-v2.6-flash-free",
  "nemotron-3.5-lightning-free", "nemotron-3.5-super-vl-free",
  "tidepool-alpha-free", "deepseek-v4.1-1017",
];

// ---------- state ----------

const nodes = new Map(); // id → record
const global_ = {
  served: 0,
  ok: 0,
  err_429: 0,
  err_other: 0,
  quota_events: 0,
  load: { running: false, target_rpm: 0, sent: 0, started: null, duration_s: 0, model: null },
};
const series = { rpm: [], t: [] }; // global rpm samples for the chart
let loadTimer = null;
let sampleTimer = null;

function nodeRec(id, api_url) {
  let n = nodes.get(id);
  if (!n) {
    n = { id, api_url, served: 0, ok: 0, err_429: 0, inflight: 0, last_used: 0, skip_until: 0,
          ram_used_pct: 0, ram_total_gb: 0, ram_free_gb: 0, loadavg: 0, cpu: 0, os: "",
          uptime_s: 0, served_total_node: 0, streak: 0, status: "active", registered: Date.now(),
          last_hb: Date.now(), lat: [], hist: [], age_s: 0, remaining_s: NODE_MAX_AGE_S,
          stalls: 0, timeouts: 0 };
    nodes.set(id, n);
  }
  if (api_url) n.api_url = api_url;
  return n;
}

// ---------- helpers ----------

const json = (res, code, obj) => { res.writeHead(code, { "Content-Type": "application/json" }); res.end(JSON.stringify(obj)); };

// GET endpoints (dashboard data) are public; mutating endpoints require the token.
const OPEN_GET = new Set(["/api/stats", "/api/url"]);

function authed(req, p) {
  // the workflow-internal listener (127.0.0.1:8444) is trusted: it is not
  // exposed through bore, so its load-generator calls need no token
  const host = req.headers.host || "";
  if (host.endsWith(`:${INTERNAL_PORT}`)) return true;
  if (req.method === "GET" && OPEN_GET.has(p)) return true;
  if (!FLEET_TOKEN) return true;
  return (req.headers.authorization || "").replace(/^Bearer\s+/i, "") === FLEET_TOKEN;
}

// /v1/* (models + chat) requires MODEL_API_KEY when configured. Accepts a
// standard `Authorization: Bearer <key>` header, `x-api-key`, or `?key=`.
function modelAuthed(req, url) {
  if (!MODEL_API_KEY) return true;
  // the loopback-only internal listener is trusted (load generator)
  const host = req.headers.host || "";
  if (host.endsWith(`:${INTERNAL_PORT}`)) return true;
  const bearer = (req.headers.authorization || "").replace(/^Bearer\s+/i, "");
  const xkey = req.headers["x-api-key"] || "";
  const qkey = url.searchParams.get("key") || url.searchParams.get("api_key") || "";
  return bearer === MODEL_API_KEY || xkey === MODEL_API_KEY || qkey === MODEL_API_KEY;
}

function healthyList() {
  const now = Date.now();
  return [...nodes.values()].filter((n) =>
    n.status === "active" &&
    now - n.last_hb < 30000 &&
    now >= n.skip_until &&
    n.inflight < 40 &&
    n.remaining_s > DRAIN_MARGIN_S);
}

// Strict round-robin: every healthy machine gets the same share of requests.
// Nodes at their concurrency cap are skipped for this turn.
let rrIdx = 0;
function pickNode(allowSkipped = false) {
  let list = healthyList();
  if (!list.length && allowSkipped) {
    // last resort: a skipped node may just have been slow to warm up; never
    // fail a request while a live machine exists
    const now = Date.now();
    list = [...nodes.values()].filter((n) =>
      n.status === "active" && now - n.last_hb < 30000 &&
      n.inflight < 40 && n.remaining_s > DRAIN_MARGIN_S);
  }
  list.sort((a, b) => a.id.localeCompare(b.id, undefined, { numeric: true }));
  if (!list.length) return null;
  for (let i = 0; i < list.length; i++) {
    const n = list[(rrIdx + i) % list.length];
    if (n.inflight < 40) { rrIdx = (rrIdx + i + 1) % list.length; return n; }
  }
  return null;
}

function rpmWindow() {
  // rough current rpm from recent latencies + sent counts
  const now = Date.now();
  let recent = 0;
  for (const n of nodes.values()) {
    for (const t of n.hist.map((h) => h.t)) if (now - t < 60000) recent++;
  }
  return recent;
}

// ---------- proxy /v1/* ----------

async function proxyV1(req, res, path) {
  const chunks = [];
  for await (const c of req) chunks.push(c);
  let body = null;
  try { body = JSON.parse(Buffer.concat(chunks).toString() || "{}"); } catch {}

  const wantsStream = body?.stream === true;
  const earlyTimer = setTimeout(() => {
    if (res.headersSent || res.writableEnded) return;
    res.writeHead(200, {
      "Content-Type": wantsStream ? "text/event-stream; charset=utf-8" : "application/json; charset=utf-8",
      "Cache-Control": "no-cache",
      "X-Fleet-Early": "1",
    });
    if (res.flushHeaders) res.flushHeaders();
    console.log(`[proxy] flushed early headers after ${EARLY_HEADERS_MS}ms (${path})`);
  }, EARLY_HEADERS_MS);

  const fail = (code, obj) => {
    clearTimeout(earlyTimer);
    if (!res.headersSent) { json(res, code, obj); return; }
    if (res.writableEnded) return;
    if (wantsStream) { res.write(`data: ${JSON.stringify(obj)}\n\ndata: [DONE]\n\n`); res.end(); }
    else res.end(JSON.stringify(obj));
  };

  for (let attempt = 0; attempt < 3; attempt++) {
    const n = pickNode(attempt > 0);
    if (!n) { fail(503, { error: { message: PUBLIC_ERROR } }); return; }
    n.inflight++; n.last_used = Date.now();
    const t0 = Date.now();
    // abort if this machine does not start answering within 30s, so the request
    // can be replayed on the next machine instead of hanging on a dead node
    const ac = new AbortController();
    const firstTimer = setTimeout(() => ac.abort(new Error("first-byte timeout")), FIRST_BYTE_MS);
    const totalTimer = setTimeout(() => ac.abort(new Error("upstream total timeout")), UPSTREAM_TOTAL_MS);
    let r;
    try {
      r = await fetch(n.api_url + path, {
        method: "POST",
        headers: { "Content-Type": "application/json", ...(FLEET_TOKEN ? { Authorization: `Bearer ${FLEET_TOKEN}` } : {}) },
        body: JSON.stringify(body || {}),
        signal: ac.signal,
      });
      clearTimeout(firstTimer); // headers arrived; let the body stream
    } catch (e) {
      clearTimeout(firstTimer); clearTimeout(totalTimer);
      // A node that was already carrying several of our requests is probably
      // just queued, not dead: don't brand it, park it for a moment only.
      const busy = n.inflight > 3;
      n.inflight--; global_.err_other++; n.timeouts++;
      if (busy) {
        n.skip_until = Date.now() + 5000;
      } else {
        n.stalls++;
        // back off further each time a node keeps failing, so a node whose
        // public tunnel died (but whose agent still heartbeats) cannot eat a
        // 25s slice on every rotation
        const mult = Math.min(8, Math.max(1, n.stalls));
        n.skip_until = Date.now() + (n.ok > 0 ? 45000 : 20000) * mult;
      }
      console.log(`[proxy] ${n.id} failed after ${Date.now() - t0}ms (${String(e).slice(0, 60)}) — retry ${attempt + 1}/3`);
      if (attempt === 2) {
        fail(504, { error: { message: PUBLIC_ERROR } });
        return;
      }
      continue;
    }

    if (r.status === 429) {
      clearTimeout(totalTimer);
      n.inflight--; n.err_429++; global_.err_429++; global_.quota_events++;
      n.skip_until = Date.now() + 60000;
      try { await r.text(); } catch {}
      continue; // try another node
    }

    if (r.status >= 400) {
      clearTimeout(firstTimer); clearTimeout(totalTimer);
      let detail = "";
      try { detail = (await r.text()).slice(0, 300); } catch {}
      n.inflight--; global_.err_other++;
      console.log(`[proxy] ${n.id} upstream HTTP ${r.status}: ${detail}`);
      if (r.status >= 500 && attempt < 2) { n.skip_until = Date.now() + 5000; continue; }
      fail(r.status, { error: { message: PUBLIC_ERROR } });
      return;
    }

    // stream the node's body straight through: SSE stays SSE, JSON stays JSON
    const ct = r.headers.get("content-type");
    if (!res.headersSent) {
      const headers = {};
      if (ct) headers["Content-Type"] = ct;
      headers["Cache-Control"] = "no-cache";
      res.writeHead(r.status, headers);
    }
    try {
      if (r.body) {
        for await (const chunk of r.body) {
          if (res.writableEnded) break;
          res.write(chunk);
        }
      }
    } catch {}
    clearTimeout(totalTimer);
    clearTimeout(earlyTimer);
    res.end();

    n.inflight--; n.lat.push(Date.now() - t0); if (n.lat.length > 50) n.lat.shift();
    n.hist.push({ t: Date.now() }); if (n.hist.length > 400) n.hist.shift();
    n.stalls = 0;
    if (r.ok) { n.served++; n.ok++; global_.served++; global_.ok++; }
    else global_.err_other++;
    return;
  }
  global_.err_other++;
  fail(503, { error: { message: PUBLIC_ERROR } });
}

// ---------- load generator ----------

function startLoad(rpm, duration_min, model) {
  stopLoad();
  global_.load = { running: true, target_rpm: rpm, sent: 0, started: Date.now(), duration_s: duration_min * 60, model };
  // 50ms floor = up to 1200 rpm (the old 300ms floor capped the generator at 200)
  const interval = Math.max(50, Math.round(60000 / rpm));
  const deadline = Date.now() + duration_min * 60000;
  loadTimer = setInterval(async () => {
    if (Date.now() > deadline) { stopLoad(); return; }
    let inflight = 0;
    for (const n of nodes.values()) inflight += n.inflight;
    if (inflight >= LOAD_MAX_INFLIGHT) return;
    global_.load.sent++;
    const t0 = Date.now();
    try {
      const r = await fetch(`http://127.0.0.1:${HTTP_PORT}/v1/chat/completions`, {
        method: "POST", headers: { "Content-Type": "application/json", ...(MODEL_API_KEY ? { Authorization: `Bearer ${MODEL_API_KEY}` } : {}) },
        body: JSON.stringify({ model, messages: [{ role: "user", content: "Reply with the single word: ok" }], max_completion_tokens: 10 }),
        signal: AbortSignal.timeout(320000),
      });
      await r.text();
    } catch {}
  }, interval);
  sampleTimer = setInterval(() => {
    series.t.push(Date.now());
    series.rpm.push(rpmWindow());
    if (series.t.length > 720) { series.t.shift(); series.rpm.shift(); }
  }, 5000);
}

function stopLoad() {
  if (loadTimer) clearInterval(loadTimer);
  loadTimer = null;
  global_.load.running = false;
}

// ---------- stats ----------

function publicUrl() {
  if (process.env.MASTER_PUBLIC_URL) return process.env.MASTER_PUBLIC_URL;
  try { return fs.readFileSync(PUBLIC_URL_FILE, "utf8").trim(); } catch { return ""; }
}

function stats() {
  const now = Date.now();
  for (const [id, n] of nodes) if (now - n.last_hb > 600000) nodes.delete(id);
  const list = [...nodes.values()].map((n) => {
    const fresh = now - n.last_hb < 30000;
    const expiring = n.remaining_s <= DRAIN_MARGIN_S;
    const status = n.status === "quota-blocked" ? "quota"
      : n.status === "draining" || expiring ? "draining"
      : n.stalls >= (n.ok > 0 ? 2 : 3) && now < n.skip_until ? "stalled"
      : fresh ? "active" : "stale";
    return {
      id: n.id, api_url: n.api_url, os: n.os, cpu: n.cpu, status,
      served: n.served, served_node: n.served_total_node, ok: n.ok, err_429: n.err_429,
      inflight: n.inflight, stalls: n.stalls, timeouts: n.timeouts,
      age_s: Math.round(n.age_s), remaining_s: Math.round(n.remaining_s),
      ram_used_pct: Math.round(n.ram_used_pct), ram_total_gb: +n.ram_total_gb.toFixed(1),
      loadavg: +n.loadavg.toFixed(2), uptime_s: n.uptime_s, streak: n.streak,
      lat_avg_ms: n.lat.length ? Math.round(n.lat.reduce((a, b) => a + b, 0) / n.lat.length) : 0,
      last_seen_s: Math.round((now - n.last_hb) / 1000),
      up_since_s: Math.round((now - n.registered) / 1000),
    };
  }).sort((a, b) => a.id.localeCompare(b.id, undefined, { numeric: true }));
  const active = list.filter((n) => n.status === "active");
  const stalled = list.filter((n) => n.status === "stalled");
  const totalInflight = list.reduce((a, n) => a + n.inflight, 0);
  return {
    fleet: {
      started: STARTED, uptime_s: Math.round((now - STARTED) / 1000),
      nodes_registered: nodes.size, nodes_active: active.length,
      nodes_quota: list.filter((n) => n.status === "quota").length,
      nodes_draining: list.filter((n) => n.status === "draining").length,
      nodes_usable: active.length,
      nodes_stale: list.filter((n) => n.status === "stale").length,
      nodes_stalled: stalled.length,
      inflight_total: totalInflight,
      served: global_.served, ok: global_.ok, err_429: global_.err_429, err_other: global_.err_other,
      quota_events: global_.quota_events, rpm_current: rpmWindow(),
      public_url: publicUrl(),
      master: { os: `${os.type()} ${os.release()}`, cpu: os.cpus().length, ram_total_gb: +(os.totalmem() / 1e9).toFixed(1), ram_free_gb: +(os.freemem() / 1e9).toFixed(1) },
    },
    load: { ...global_.load },
    nodes: list,
    series: { t: series.t, rpm: series.rpm },
    models: FALLBACK_MODELS,
  };
}

// ---------- request router ----------

async function route(req, res) {
  const url = new URL(req.url, "https://fleet");
  const p = url.pathname;

  // the model API (/v1/*) requires MODEL_API_KEY when it is configured
  if ((p === "/v1" || p.startsWith("/v1/")) && !modelAuthed(req, url)) {
    json(res, 401, { error: { message: "invalid or missing api key", type: "invalid_request_error" } });
    return;
  }

  if (req.method === "GET" && (p === "/" || p === "/index.html")) {
    const html = fs.readFileSync(new URL("./public/index.html", import.meta.url));
    res.writeHead(200, { "Content-Type": "text/html; charset=utf-8" });
    res.end(String(html).replace("</head>", `<script>window.FLEET_TOKEN=${JSON.stringify(FLEET_TOKEN)}</script></head>`));
    return;
  }
  if (p === "/favicon.ico") { res.writeHead(204); res.end(); return; }

  if (req.method === "GET" && (p === "/v1" || p === "/v1/")) {
    json(res, 200, {
      ok: true, base_url: `${publicUrl()}/v1`, auth: MODEL_API_KEY ? "required: Authorization: Bearer <key>" : "no key required",
      endpoints: ["/v1/models", "/v1/chat/completions", "/v1/messages", "/v1/responses"],
    });
    return;
  }

  if (!authed(req, p) && !p.startsWith("/v1/")) { json(res, 401, { error: "bad fleet token" }); return; }

  if (req.method === "POST" && p === "/api/register") {
    const b = JSON.parse(await read(req));
    nodeRec(String(b.node_id || "").slice(0, 40), b.api_url);
    const n = nodes.get(String(b.node_id).slice(0, 40));
    n.os = String(b.os || "").slice(0, 60); n.cpu = b.cpu | 0;
    console.log(`[register] ${b.node_id} → ${b.api_url} (${b.os}, ${b.cpu} cpu)`);
    json(res, 200, { ok: true });
    return;
  }
  if (req.method === "POST" && p === "/api/heartbeat") {
    const b = JSON.parse(await read(req));
    const id = String(b.node_id || "").slice(0, 40);
    if (!nodes.has(id)) { nodeRec(id, b.api_url); }
    const n = nodes.get(id);
    n.last_hb = Date.now();
    for (const k of ["ram_used_pct", "ram_total_gb", "ram_free_gb", "loadavg", "cpu", "uptime_s", "served_total_node", "streak", "age_s", "remaining_s"]) {
      if (b[k] !== undefined) n[k] = b[k];
    }
    if (b.os) n.os = String(b.os).slice(0, 60);
    if (b.api_url) n.api_url = b.api_url;
    if (b.status) n.status = String(b.status).slice(0, 20);
    json(res, 200, { ok: true });
    return;
  }
  if (req.method === "GET" && p === "/api/stats") { json(res, 200, stats()); return; }
  if (req.method === "GET" && p === "/api/url") {
    json(res, 200, { url: publicUrl(), models: FALLBACK_MODELS });
    return;
  }
  if (req.method === "POST" && p === "/api/load/start") {
    const rpm = Math.min(1000, Number(url.searchParams.get("rpm") || "60"));
    const dmin = Math.min(120, Number(url.searchParams.get("duration_min") || "10"));
    const model = (url.searchParams.get("model") || "big-pickle").slice(0, 60);
    startLoad(rpm, dmin, model);
    console.log(`[load] target=${rpm}rpm duration=${dmin}min model=${model}`);
    json(res, 200, { ok: true, ...global_.load });
    return;
  }
  if (req.method === "POST" && p === "/api/load/stop") {
    stopLoad();
    console.log("[load] stopped");
    json(res, 200, { ok: true, ...global_.load });
    return;
  }

  if (p.startsWith("/v1/")) {
    if (req.method === "GET" && p === "/v1/models") {
      json(res, 200, { object: "list", data: FALLBACK_MODELS.map((m) => ({ id: m, object: "model", owned_by: "Routly-SelfHost" })) });
      return;
    }
    if (req.method === "POST") return void (await proxyV1(req, res, p));
  }

  json(res, 404, { error: `no route ${req.method} ${p}` });
}

function read(req) {
  return new Promise(async (resolve) => {
    let b = "";
    for await (const c of req) b += c;
    resolve(b);
  });
}

// ---------- boot ----------

http.createServer(route).listen(HTTP_PORT, "0.0.0.0", () =>
  console.log(`[master] dashboard on http://0.0.0.0:${HTTP_PORT}`));
http.createServer(route).listen(INTERNAL_PORT, "127.0.0.1", () =>
  console.log(`[master] internal http on 127.0.0.1:${INTERNAL_PORT}`));

process.on("SIGTERM", () => { stopLoad(); process.exit(0); });
