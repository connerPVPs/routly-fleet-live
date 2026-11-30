// fleet/keeper.mjs — long-lived node keeper. Runs on the always-on master VM
// and keeps N GitHub Actions node runners alive by dispatching fleet-node.yml.
// Nodes drain/exit before their 6h limit (or on quota/stall); this loop notices
// the deficit and starts fresh-IP replacements. It never runs more than MAXN
// node jobs at once (free-plan concurrent-job ceiling).
//
// Env: GH_TOKEN (required), REPO=owner/name, MASTER_PUBLIC_URL (required),
//      MASTER_LOCAL=http://127.0.0.1:8443, TARGET=19, MAXN=19,
//      NODE_DURATION_MIN=350, KEEPER_INTERVAL_MS=30000, KEEPER_MAX_SPAWN=5

const REPO = process.env.REPO || "connerPVPs/ubuntu";
const TOKEN = process.env.GH_TOKEN || "";
const MASTER_LOCAL = process.env.MASTER_LOCAL || "http://127.0.0.1:8443";
const MASTER_PUBLIC_URL = process.env.MASTER_PUBLIC_URL || "";
const TARGET = Number(process.env.TARGET || 19);
const MAXN = Number(process.env.MAXN || 19);
const NODE_DURATION_MIN = Number(process.env.NODE_DURATION_MIN || 350);
const INTERVAL = Number(process.env.KEEPER_INTERVAL_MS || 30000);
const MAX_SPAWN = Number(process.env.KEEPER_MAX_SPAWN || 5);

const log = (...a) => console.log(new Date().toISOString().slice(11, 19), ...a);

function gh(path, opts = {}) {
  return fetch(`https://api.github.com${path}`, {
    ...opts,
    headers: {
      Authorization: `Bearer ${TOKEN}`,
      Accept: "application/vnd.github+json",
      "X-GitHub-Api-Version": "2022-11-28",
      ...(opts.body ? { "Content-Type": "application/json" } : {}),
      ...(opts.headers || {}),
    },
    signal: AbortSignal.timeout(20000),
  });
}

async function countRuns(status) {
  const r = await gh(`/repos/${REPO}/actions/workflows/fleet-node.yml/runs?status=${status}&per_page=1`);
  if (!r.ok) throw new Error(`runs ${status} HTTP ${r.status}`);
  const j = await r.json();
  return j.total_count || 0;
}

async function dispatchNode(id, minutes) {
  const r = await gh(`/repos/${REPO}/actions/workflows/fleet-node.yml/dispatches`, {
    method: "POST",
    body: JSON.stringify({
      ref: "main",
      inputs: { master_url: MASTER_PUBLIC_URL, node_id: id, duration_min: String(minutes) },
    }),
  });
  if (!r.ok) throw new Error(`dispatch HTTP ${r.status}: ${(await r.text()).slice(0, 160)}`);
}

async function masterStats() {
  const r = await fetch(`${MASTER_LOCAL}/api/stats`, { signal: AbortSignal.timeout(8000) });
  if (!r.ok) throw new Error(`stats HTTP ${r.status}`);
  return (await r.json()).fleet;
}

async function tick() {
  let f;
  try { f = await masterStats(); }
  catch (e) { log("master unreachable:", String(e).slice(0, 80)); return; }

  const [running, queued] = await Promise.all([countRuns("in_progress"), countRuns("queued")]);
  const slots = Math.max(0, MAXN - running - queued);
  const active = f.nodes_active || 0;
  const inflight = f.inflight_total || 0;

  let deficit = TARGET - active;
  if (active > 0 && inflight > active * 6) deficit += 1; // live nodes saturated
  let spawn = Math.max(0, Math.min(deficit, slots, MAX_SPAWN));

  log(`active=${active} quota=${f.nodes_quota} stalled=${f.nodes_stalled} draining=${f.nodes_draining}` +
      ` inflight=${inflight} running=${running} queued=${queued} slots=${slots} deficit=${deficit} spawn=${spawn}`);

  for (let i = 1; i <= spawn; i++) {
    const id = `node-r${Math.floor(Date.now() / 1000)}-${i}`;
    try {
      await dispatchNode(id, NODE_DURATION_MIN);
      log(`dispatched ${id} (${NODE_DURATION_MIN}m)`);
    } catch (e) {
      log(`dispatch ${id} failed:`, String(e).slice(0, 120));
    }
  }
}

if (!TOKEN) { console.error("GH_TOKEN required"); process.exit(1); }
if (!MASTER_PUBLIC_URL) { console.error("MASTER_PUBLIC_URL required"); process.exit(1); }
log(`keeper start repo=${REPO} target=${TARGET} maxn=${MAXN} master=${MASTER_PUBLIC_URL}`);

let stopping = false;
process.on("SIGTERM", () => { stopping = true; process.exit(0); });

for (;;) {
  try { await tick(); } catch (e) { log("tick error:", String(e).slice(0, 160)); }
  if (stopping) break;
  await new Promise((r) => setTimeout(r, INTERVAL));
}
