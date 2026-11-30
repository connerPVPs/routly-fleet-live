// fleet/node-agent.mjs — runs beside the gateway on each opencode node.
// Registers with the master, heartbeats RAM/CPU/uptime/served every 10s, and
// reports quota-blocked status so the master skips that node for 30s.
//
// Env: MASTER_URL (required, http://bore.pub:PORT)
//      NODE_ID (default: hostname)
//      NODE_PUBLIC_URL (required for a routable node, e.g. http://bore.pub:PORT)
//      GATEWAY_PORT=8787
//      FLEET_TOKEN (default: hardcoded shared token)

import os from "node:os";

const MASTER = process.env.MASTER_URL;
if (!MASTER) { console.error("MASTER_URL required"); process.exit(1); }
const TOKEN = process.env.FLEET_TOKEN || "ocfleet-2026-shared";
const NODE_ID = process.env.NODE_ID || os.hostname();
const GATEWAY_PORT = Number(process.env.GATEWAY_PORT || 8787);
const GW = `http://127.0.0.1:${GATEWAY_PORT}`;
const PUBLIC_URL = process.env.NODE_PUBLIC_URL || "";
// runner lifetime accounting: GitHub kills a job at 6h, so the node must stop
// taking work a few minutes before that and let the keeper replace it.
const STARTED_AT = Number(process.env.NODE_STARTED_AT || Math.floor(Date.now() / 1000));
const DURATION_MIN = Number(process.env.NODE_DURATION_MIN || 350);
const DRAIN_MARGIN_S = 300;

let quotaStreak = 0;
let lastBlocked = false;

async function gw(path, timeout = 5000) {
  const r = await fetch(GW + path, { signal: AbortSignal.timeout(timeout) });
  if (!r.ok) throw new Error(`${path} HTTP ${r.status}`);
  return r.json();
}

function ram() {
  const total = os.totalmem(), free = os.freemem();
  return { total_gb: total / 1e9, free_gb: free / 1e9, used_pct: ((total - free) / total) * 100 };
}

function ip() {
  const ifs = os.networkInterfaces();
  for (const k of Object.keys(ifs)) for (const i of ifs[k] || []) if (!i.internal && i.family === "IPv4") return i.address;
  return "127.0.0.1";
}

const apiUrl = PUBLIC_URL || `http://${ip()}:${GATEWAY_PORT}`;

function post(path, obj) {
  return fetch(MASTER + path, {
    method: "POST",
    headers: { "Content-Type": "application/json", ...(TOKEN ? { Authorization: `Bearer ${TOKEN}` } : {}) },
    body: JSON.stringify(obj),
    signal: AbortSignal.timeout(8000),
  }).catch(() => {});
}

async function tick() {
  try {
    const h = await gw("/health");
    // quota gate: the upstream free tier 429s /v1/models on a blocked IP
    let quota = 0;
    try {
      const r = await fetch(`${GW}/v1/models`, { signal: AbortSignal.timeout(10000) });
      if (r.status === 429 || r.status === 403) quota = 1;
    } catch {}
    quotaStreak = quota ? quotaStreak + 1 : 0;
    const blocked = quotaStreak >= 3;
    if (blocked !== lastBlocked) {
      console.log(`[agent] ${NODE_ID} quota state → ${blocked ? "BLOCKED" : "ok"}`);
      lastBlocked = blocked;
    }

    const r = ram();
    const load = os.loadavg()[0];
    const age_s = Math.max(0, Math.floor(Date.now() / 1000) - STARTED_AT);
    const remaining_s = DURATION_MIN * 60 - age_s;
    const draining = remaining_s <= DRAIN_MARGIN_S;
    await post("/api/heartbeat", {
      node_id: NODE_ID,
      api_url: apiUrl,
      os: `${os.type()} ${os.release()}`,
      cpu: os.cpus().length,
      ram_used_pct: r.used_pct, ram_total_gb: r.total_gb, ram_free_gb: r.free_gb,
      loadavg: load, uptime_s: Math.round(os.uptime()),
      age_s, remaining_s,
      status: blocked ? "quota-blocked" : draining ? "draining" : "active",
      quota_streak: quotaStreak,
      served_total_node: h.served || 0,
      ok_count: h.ok_count || 0,
      inflight: (h.instances || []).reduce((a, i) => a + (i.inflight || 0), 0),
      instances: (h.instances || []).length,
    });
    console.log(`[hb] ${NODE_ID} ram ${r.used_pct.toFixed(0)}% load ${load.toFixed(2)} served ${h.served || 0} blocked=${blocked} remaining=${Math.round(remaining_s / 60)}m`);
  } catch (e) {
    console.error("[hb] failed:", String(e).slice(0, 120));
  }
}

const r = ram();
await post("/api/register", {
  node_id: NODE_ID,
  api_url: apiUrl,
  os: `${os.type()} ${os.release()}`,
  cpu: os.cpus().length,
});
console.log(`[agent] registered ${NODE_ID} → ${apiUrl} with master ${MASTER}`);
tick();
setInterval(tick, 5000);
