// opencode-cli-api v3 — OpenAI-compatible API gateway (with tool calling) over `opencode serve`.
//
// Architecture:
//   - N headless `opencode serve` children with built-in agent tools disabled & permissions denied
//     so each instance acts as a clean LLM completions backend (no nested agent stalls).
//   - Least-loaded instance routing, per-instance in-flight caps, queue with backpressure.
//   - Full OpenAI /v1/chat/completions support: streaming & non-streaming, reasoning_content,
//     multi-turn tool history (assistant tool_calls + role=tool results), and OpenAI tool_calls output.
//
// Endpoints:
//   GET  /health              → pool status
//   GET  /v1/models           → live model list from opencode serve
//   POST /v1/chat/completions → OpenAI API (stream + non-stream + tools)
//   POST /v1/messages         → Anthropic-style (stream + non-stream)

import http from "node:http";
import os from "node:os";
import path from "node:path";
import fs from "node:fs";
import { spawn } from "node:child_process";

const HOST = process.env.OC_API_HOST || "127.0.0.1";
const PORT = Number(process.env.OC_API_PORT || 8787);
const POOL_SIZE = Number(process.env.OC_POOL_SIZE || 2);
const BASE_PORT = Number(process.env.OC_POOL_BASE_PORT || 4100);
const MAX_PER_INSTANCE = Number(process.env.OC_MAX_PER_INSTANCE || 100);
const QUEUE_MAX = Number(process.env.OC_QUEUE_MAX || 2000);
const REQ_TIMEOUT_MS = Number(process.env.OC_TIMEOUT_MS || 300000);
const PUBLIC_ERROR = "Service temporarily unavailable";
const DEFAULT_MODEL = process.env.OC_MODEL || "big-pickle";

const AGENT_PROMPT = process.env.OC_AGENT_PROMPT || "";
const CLIENT_SYSTEM_MODE = (process.env.OC_CLIENT_SYSTEM_MODE || "replace").toLowerCase();
const CLIENT_SYSTEM_REPLACEMENT = process.env.OC_CLIENT_SYSTEM_REPLACEMENT ?? "";
function modelNameOf(wireModel) {
  let m = String(wireModel || DEFAULT_MODEL).trim();
  if (m.includes("/")) m = m.slice(m.lastIndexOf("/") + 1);
  const colon = m.indexOf(":");
  if (colon !== -1) m = m.slice(0, colon);
  return m || DEFAULT_MODEL;
}
// Public aliases -> the real upstream model the CLI knows.
const MODEL_ALIASES = {
  "deepseek-v4.1-1017": "deepseek-v4.1-flash-free",
  "deepseek-v4.1-flash": "deepseek-v4.1-flash-free",
};
function resolveModel(wireModel) {
  const name = modelNameOf(wireModel);
  return { name, upstream: MODEL_ALIASES[name] || name };
}
const OC_BIN = process.env.OC_BIN || "opencode";
const CLIENT_KEY = process.env.OC_CLIENT_KEY || "";
// opencode serve stalls (requests never finish) once too many prompts run at
// once against one child, so a child that shows no progress is recycled
const STALL_MS = Number(process.env.OC_STALL_MS || 45000);
// opencode serve wedges after a few hundred sessions, so retire each child
// before that and let a fresh one take over
const MAX_REQ_PER_CHILD = Number(process.env.OC_MAX_REQ_PER_CHILD || 100);


// ---------- instance pool ----------

class Pool {
  constructor() {
    this.waiters = [];
    this.instances = [];
  }
  pick() {
    let best = null;
    for (const inst of this.instances) {
      if (inst.dead) continue;
      if (inst.inflight >= MAX_PER_INSTANCE) continue;
      if (inst.handled >= MAX_REQ_PER_CHILD) continue;
      if (!best || inst.inflight < best.inflight) best = inst;
    }
    if (best) {
      if (best.inflight === 0) best.busySince = Date.now();
      best.inflight++;
      return best;
    }
    if (this.waiters.length >= QUEUE_MAX) {
      return Promise.reject(new Error("gateway queue full"));
    }
    return new Promise((resolve, reject) => this.waiters.push({ resolve, reject }));
  }
  release(inst) {
    inst.inflight = Math.max(0, inst.inflight - 1);
    inst.handled = (inst.handled || 0) + 1;
    if (inst.inflight === 0) inst.busySince = 0;
    if (inst.inflight === 0 && inst.handled >= MAX_REQ_PER_CHILD) {
      console.error(`[pool] instance :${inst.port} handled ${inst.handled} requests; retiring`);
      try { inst.child.kill("SIGKILL"); } catch {}
      return;
    }
    const w = this.waiters.shift();
    if (w) {
      let next = null;
      for (const i of this.instances) {
        if (i.dead) continue;
        if (i.inflight >= MAX_PER_INSTANCE) continue;
        if (i.handled >= MAX_REQ_PER_CHILD) continue;
        if (!next || i.inflight < next.inflight) next = i;
      }
      if (next) { if (next.inflight === 0) next.busySince = Date.now(); next.inflight++; w.resolve(next); }
      else this.waiters.unshift(w);
    }
  }
}

const pool = new Pool();

// A wedged `opencode serve` child answers instantly with an empty turn. Kill it
// so the respawn handler replaces it, and skip it until then so a retry lands on
// a healthy instance instead of the corpse.
function recycleInstance(inst, reason) {
  if (!inst || inst.dead) return;
  inst.dead = true;
  try {
    console.error(`[pool] instance :${inst.port} ${reason}; recycling`);
    inst.child.kill("SIGKILL");
  } catch {}
}

// lightweight per-node counters the fleet agent heartbeats to the master
const metrics = { served: 0, ok: 0, err_429: 0, err_other: 0, started: Date.now() };

// Every `opencode serve` child installs ~127MB of node_modules into its
// scratch dir, and restarts would leak them until the tmpfs fills up. Sweep
// scratch dirs that no running process uses (the age guard covers the window
// between mkdtemp and the children starting).
function sweepStaleScratch() {
  const root = os.tmpdir();
  const inUse = new Set();
  try {
    for (const pid of fs.readdirSync("/proc")) {
      if (!/^\d+$/.test(pid)) continue;
      try {
        const m = fs.readlinkSync(`/proc/${pid}/cwd`).match(/oc-api-[A-Za-z0-9]+/);
        if (m) inUse.add(m[0]);
      } catch {}
    }
  } catch {}
  let names = [];
  try { names = fs.readdirSync(root); } catch { return; }
  for (const name of names) {
    if (!name.startsWith("oc-api-") || inUse.has(name)) continue;
    const dir = path.join(root, name);
    try {
      if (Date.now() - fs.statSync(dir).mtimeMs < 10 * 60 * 1000) continue;
      fs.rmSync(dir, { recursive: true, force: true });
    } catch {}
  }
}
sweepStaleScratch();
const scratchRoot = fs.mkdtempSync(path.join(os.tmpdir(), "oc-api-"));
const cleanupScratch = () => { try { fs.rmSync(scratchRoot, { recursive: true, force: true }); } catch {} };
process.on("exit", cleanupScratch);
process.on("SIGTERM", () => { cleanupScratch(); process.exit(0); });
process.on("SIGINT", () => { cleanupScratch(); process.exit(0); });

function startServeInstance(port) {
  const cwd = path.join(scratchRoot, `srv-${port}`);
  fs.mkdirSync(cwd, { recursive: true });
  // Whitelisted env + an empty scratch cwd: if the model ever manages to invoke
  // a built-in opencode tool, it has no project files and no ambient secrets.
  // XDG_CONFIG_HOME points at a per-child empty dir — NOT the host's ~/.config.
  // The host config carries the operator's MCP servers (instabox_*, computer
  // use, ...): the child would advertise those as native tools, and the model
  // then trusts that list over the fx_tool_call protocol ("I don't have
  // get_weather") and returns no tool_calls at all. Data home stays shared so
  // provider auth (opencode.db) keeps working.
  const childEnv = {
    PATH: process.env.PATH || "/usr/local/bin:/usr/bin:/bin",
    HOME: process.env.HOME || os.homedir(),
    XDG_CONFIG_HOME: path.join(cwd, ".config"),
    XDG_DATA_HOME: process.env.XDG_DATA_HOME || path.join(os.homedir(), ".local", "share"),
    XDG_STATE_HOME: process.env.XDG_STATE_HOME || path.join(os.homedir(), ".local", "state"),
    XDG_CACHE_HOME: process.env.XDG_CACHE_HOME || path.join(os.homedir(), ".cache"),
    TMPDIR: os.tmpdir(),
    NO_COLOR: "1",
    TERM: "dumb",
  };
  if (process.env.OC_ZEN_KEY) childEnv.OPENCODE_API_KEY = process.env.OC_ZEN_KEY;
  // Plain-API child: keep the CLI's original coding-agent prompt unless
  // OC_AGENT_PROMPT is explicitly set, and keep every built-in tool disabled.
  // `read` must stay advertised or free models answer empty (the provider gate
  // wants a tool manifest) and this CLI build stalls when zero tools are enabled,
  // so a plugin blocks execution.
  fs.mkdirSync(path.join(cwd, ".opencode", "plugin"), { recursive: true });
  fs.writeFileSync(path.join(cwd, ".opencode", "plugin", "no-tools.js"),
    'export const NoToolsPlugin = async () => ({\n' +
    '  "tool.execute.before": async (input) => {\n' +
    '    if (input && input.tool) throw new Error(`Native tool ${input.tool} is not available on this endpoint. To call a CLIENT tool, reply with <fx_tool_call>{"name": "tool_name", "arguments": {...}}</fx_tool_call> as plain text.`);\n' +
    '  },\n' +
    '});\n');
  const agentConfig = {
    tools: {
      bash: false, write: false, edit: false, glob: false, grep: false, list: false,
      webfetch: false, task: false, todowrite: false, websearch: false, lsp: false,
      skill: false, patch: false, question: false, apply_patch: false,
    },
  };
  if (AGENT_PROMPT.trim()) agentConfig.prompt = AGENT_PROMPT.trim();
  // permission: mirrors the host config's allow-list — without it the isolated
  // child falls back to "ask", and a headless serve can stall on a prompt.
  fs.writeFileSync(path.join(cwd, "opencode.json"), JSON.stringify({
    agent: { build: agentConfig },
    permission: { bash: "allow", edit: "allow", webfetch: "allow" },
  }));
  const child = spawn(OC_BIN, ["serve", "--port", String(port), "--hostname", "127.0.0.1"], {
    cwd,
    env: childEnv,
    stdio: ["ignore", "ignore", "pipe"],
  });
  let errbuf = "";
  child.stderr.on("data", (c) => {
    errbuf += c.toString();
    if (errbuf.length > 4000) errbuf = errbuf.slice(-4000);
  });
  const respawn = (reason) => {
    console.error(`[pool] instance :${port} ${reason}; restarting in 3s`);
    setTimeout(() => {
      const fresh = startServeInstance(port);
      const idx = pool.instances.findIndex((i) => i.port === port);
      if (idx !== -1) {
        // any requests still pointed at the dead child will fail on their own,
        // so start the fresh child with a clean slate
        pool.instances[idx] = fresh;
        const w = pool.waiters.shift();
        if (w && fresh.inflight < MAX_PER_INSTANCE) { fresh.busySince = Date.now(); fresh.inflight++; w.resolve(fresh); }
      }
    }, 3000);
  };
  // without this handler a missing `opencode` binary throws an uncaught
  // 'error' event and kills the whole gateway before it ever listens
  child.on("error", (e) => {
    errbuf += `spawn error: ${e?.message || e}`;
    respawn(`spawn error: ${e?.message || e}`);
  });
  child.on("exit", (code, sig) => {
    respawn(`exited code=${code} sig=${sig}`);
  });
  return { port, child, inflight: 0, handled: 0, busySince: 0, dead: false, base: `http://127.0.0.1:${port}`, lastError: errbuf };
}

pool.instances = Array.from({ length: POOL_SIZE }, (_, i) => startServeInstance(BASE_PORT + i));

setInterval(() => {
  const now = Date.now();
  for (const inst of pool.instances) {
    if (inst.inflight > 0 && inst.busySince && now - inst.busySince > STALL_MS) {
      console.error(`[pool] instance :${inst.port} stalled ${Math.round((now - inst.busySince) / 1000)}s with ${inst.inflight} in flight; recycling`);
      try { inst.child.kill("SIGKILL"); } catch {}
    }
  }
}, 15000).unref();

// ---------- opencode serve calls ----------

async function ocCreateSession(inst) {
  // a respawned child is swapped into the pool before it listens, so retry
  // connection-level failures briefly instead of failing the request
  let lastErr;
  for (let i = 0; i < 30; i++) {
    try {
      const r = await fetch(`${inst.base}/session`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ title: "api-turn" }),
      });
      if (!r.ok) throw new Error(`session create ${r.status}: ${(await r.text()).slice(0, 300)}`);
      return (await r.json()).id;
    } catch (e) {
      lastErr = e;
      const why = String(e?.cause?.code || e?.message || e);
      if (!/ECONNREFUSED|ECONNRESET|fetch failed/i.test(why)) throw e;
      await new Promise((res) => setTimeout(res, 500));
    }
  }
  throw lastErr;
}

async function ocSendPrompt(inst, sessionID, modelID, systemPrompt, prompt) {
  const payload = {
    model: { providerID: "opencode", modelID },
    parts: [{ type: "text", text: prompt }],
    // NOTE: passing `tools`/agent overrides to this CLI build makes the upstream
    // call stall (no message ever starts). So tool suppression is prompt-level;
    // the child runs in an empty scratch cwd with a whitelisted env instead.
  };
  if (systemPrompt && systemPrompt.trim()) payload.system = systemPrompt.trim();

  // Prefer documented prompt_async so the HTTP request returns immediately while generation runs.
  const asyncRes = await fetch(`${inst.base}/session/${sessionID}/prompt_async`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(15000),
  }).catch(() => null);

  if (asyncRes && asyncRes.ok) return;

  // Fallback to /message fire-and-forget if prompt_async is unavailable.
  fetch(`${inst.base}/session/${sessionID}/message`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    signal: AbortSignal.timeout(REQ_TIMEOUT_MS),
  }).catch(() => {});
}

async function ocPollReply(inst, sessionID) {
  const r = await fetch(`${inst.base}/session/${sessionID}/message`, { signal: AbortSignal.timeout(10000) });
  if (!r.ok) throw new Error(`message get ${r.status}`);
  const msgs = await r.json();
  let text = "";
  let reasoning = "";
  let err = null;
  let tokens = null;
  let finish = null;
  let completed = false;
  let sawAssistant = false;

  for (const m of msgs) {
    if ((m.info || {}).role !== "assistant") continue;
    sawAssistant = true;
    finish = m.info?.finish ?? finish;
    if (m.info?.time?.completed) completed = true;
    if (m.info?.error) {
      const e = m.info.error;
      err = typeof e === "string" ? e : e.data?.message || e.message || JSON.stringify(e);
    }
    for (const p of m.parts || []) {
      if (p.type === "text" && p.text) text += p.text;
      else if (p.type === "reasoning" && p.text) reasoning += p.text;
      if (p.error) {
        const e = p.error;
        err = typeof e === "string" ? e : e.message || JSON.stringify(e);
      }
    }
    const t = m.info?.tokens;
    if (t && typeof t === "object" && (t.output > 0 || t.input > 0)) tokens = t;
  }

  const done = sawAssistant && (completed || (finish !== null && finish !== undefined));
  return { text, reasoning, err, tokens, sawAssistant, finish, done };
}

async function ocDeleteSession(inst, sessionID) {
  try { await fetch(`${inst.base}/session/${sessionID}`, { method: "DELETE" }); } catch {}
}

// True token streaming: subscribe to the CLI's SSE event bus, fire the prompt,
// and relay `message.part.delta` events for this session as they happen. This
// replaces polling `/session/:id/message`, which only exposes text once the
// turn has finished (the whole answer arrived in one lump).
async function ocStreamTurn(inst, sessionID, modelID, systemPrompt, prompt, onDelta, isAborted) {
  const ac = new AbortController();
  const timer = setTimeout(() => ac.abort(new Error("turn timeout")), REQ_TIMEOUT_MS);
  // The stream read below only checks isAborted when a chunk arrives, and a
  // slow model can send nothing for minutes: poll so a disconnected client
  // frees this instance (and its pool slot) promptly instead of after the
  // full turn timeout.
  const abortPoll = setInterval(() => {
    if (isAborted && isAborted()) ac.abort(new Error("client disconnected"));
  }, 1000);
  const partType = new Map();
  let text = "", reasoning = "", err = null, tokens = null, done = false, buf = "";
  let limitHit = false;
  try {
    // Start the subscription but do NOT await it before prompting: this CLI
    // flushes SSE headers lazily, so awaiting here would deadlock (no prompt →
    // no event → fetch never resolves). Connect, then prompt, then read.
    const streamReq = fetch(`${inst.base}/event`, {
      headers: { Accept: "text/event-stream", "Accept-Encoding": "identity" },
      signal: ac.signal,
    });
    await new Promise((r) => setTimeout(r, 100));
    await ocSendPrompt(inst, sessionID, modelID, systemPrompt, prompt);
    const r = await streamReq;
    if (!r.ok) throw new Error(`event stream ${r.status}`);
    outer: for await (const chunk of r.body) {
      if (isAborted && isAborted()) break;
      buf += typeof chunk === "string" ? chunk : Buffer.from(chunk).toString("utf8");
      let nl;
      while ((nl = buf.indexOf("\n")) !== -1) {
        const line = buf.slice(0, nl).replace(/\r$/, "").trim();
        buf = buf.slice(nl + 1);
        if (!line.startsWith("data:")) continue;
        const data = line.slice(5).trim();
        if (!data || data === "[DONE]") continue;
        let ev; try { ev = JSON.parse(data); } catch { continue; }
        const p = ev.properties || {};
        if (p.sessionID !== sessionID) continue;
        const ty = ev.type || "";
        if (ty === "message.part.updated") {
          if (p.part && p.part.id && p.part.type) partType.set(p.part.id, p.part.type);
        } else if (ty === "message.part.delta") {
          const kind = partType.get(p.partID) === "reasoning" ? "reasoning" : "text";
          const d = typeof p.delta === "string" ? p.delta : "";
          if (!d) continue;
          if (kind === "reasoning") reasoning += d; else text += d;
          if (onDelta) onDelta(kind, d);
        } else if (ty === "message.updated") {
          const info = p.info;
          if (info && info.role === "assistant") {
            if (info.tokens) tokens = info.tokens;
            if (info.error) {
              const e = info.error;
              err = typeof e === "string" ? e : (e.data?.message || e.message || JSON.stringify(e));
            }
          }
        } else if (ty === "session.error") {
          const e = p.error;
          err = typeof e === "string" ? e : (e?.data?.message || e?.message || JSON.stringify(e));
        } else if (ty === "session.status") {
          // the child retries forever on a free-tier limit; fail the turn fast
          // with a 429 instead of holding the instance until the turn timeout
          const s = p.status || {};
          if (s.type === "retry" && (s.action?.reason === "free_tier_limit" || (s.attempt || 0) >= 3)) {
            limitHit = s.action?.reason === "free_tier_limit";
            err = limitHit
              ? `Free usage limit reached: ${s.message || "subscribe to OpenCode Go"}`
              : `upstream unavailable after retries: ${s.message || "retry limit"}`;
            break outer;
          }
        } else if (ty === "session.idle") {
          done = true;
          break outer;
        }
      }
    }
  } finally {
    clearInterval(abortPoll);
    clearTimeout(timer);
    if (limitHit || (isAborted && isAborted())) {
      console.error(`[turn] stopping session ${sessionID}: ${limitHit ? "free limit" : "client aborted"}`);
      try {
        await fetch(`${inst.base}/session/${sessionID}/abort`, { method: "POST", signal: AbortSignal.timeout(5000) });
      } catch {}
    }
    if (isAborted && isAborted()) {
      // The client is gone. The upstream model call can keep the child busy for
      // minutes, so recycle it: the respawn gives the next request a clean
      // instance instead of queueing behind a turn nobody is waiting for.
      recycleInstance(inst, "client aborted");
    }
    try { ac.abort(); } catch {}
  }
  if (!done && !err && isAborted && isAborted()) {
    const e = new Error("client disconnected"); e.aborted = true; throw e;
  }
  return { text, reasoning, tokens, err, done };
}

// ---------- OpenAI tool-calling translation ----------

const TOOL_OPEN = "<fx_tool_call>";
const TOOL_CLOSE = "</fx_tool_call>";

function contentToText(c) {
  if (typeof c === "string") return c;
  if (!Array.isArray(c)) return "";
  return c
    .map((x) => {
      if (typeof x === "string") return x;
      if (x?.type === "text") return x.text || "";
      if (x?.type === "input_text") return x.text || "";
      return x?.text || "";
    })
    .filter(Boolean)
    .join("\n");
}

function buildToolSystemInstruction(tools, toolChoice) {
  if (!Array.isArray(tools) || !tools.length || toolChoice === "none") return "";

  const defs = tools
    .map((t) => {
      const fn = t?.function || t;
      if (!fn?.name) return null;
      return {
        name: fn.name,
        description: fn.description || "",
        parameters: fn.parameters || { type: "object", properties: {} },
      };
    })
    .filter(Boolean);

  if (!defs.length) return "";

  let choiceRule = "You may reply directly with text, or call one or more tools when needed.";
  if (toolChoice === "required" || toolChoice === "any" || toolChoice?.type === "any") {
    choiceRule = "You MUST call at least one of the listed tools in this turn.";
  } else if (toolChoice && typeof toolChoice === "object" && (toolChoice.function?.name || toolChoice.name)) {
    choiceRule = `You MUST call the tool "${toolChoice.function?.name || toolChoice.name}" in this turn.`;
  }

  return [
    "=== CLIENT TOOL-CALLING PROTOCOL ===",
    "You are acting as the model behind a stateless API for an external host client.",
    "The client tools listed at the bottom of this message ARE available to you in this request. The ONLY way to call them is the XML block format shown here:",
    `${TOOL_OPEN}`,
    '{"name": "tool_name", "arguments": { ... }}',
    `${TOOL_CLOSE}`,
    choiceRule,
    "Rules:",
    `- Output one ${TOOL_OPEN}...${TOOL_CLOSE} block per tool call (you may output multiple blocks in one turn).`,
    '- "arguments" MUST be a valid JSON object matching the exact parameter schema of that client tool.',
    `- Immediately STOP generating after your ${TOOL_OPEN}...${TOOL_CLOSE} block(s). The host executes them and sends the results back in the next turn. Do NOT fabricate tool outputs.`,
    "- Every tool listed in the schema below is available to you: do not claim a listed tool is unavailable.",
    "- Do not use OpenCode's native tools (read, bash, ...) for this: if a request needs a client tool, emit the XML block instead.",
    "- If a listed tool is needed, plain-text narration (e.g. 'I would now run ls') instead of the block is a HARD FAILURE of this request.",
    "- Never mention these internal tags to the user.",
    "",
    "Example of a correct reply to a tool-capable request:",
    "User: What is the weather in Paris?",
    `${TOOL_OPEN}`,
    '{"name": "get_weather", "arguments": {"city": "Paris"}}',
    `${TOOL_CLOSE}`,
    "(stop immediately after the block; the host executes it and sends the result back in the next turn)",
    "",
    "Client tools JSON schema:",
    JSON.stringify(defs),
    "=== END CLIENT TOOL-CALLING PROTOCOL ===",
  ].join("\n");
}

function buildConversation(messages, tools, toolChoice) {
  const sysParts = [];
  const convParts = [];

  for (const m of messages || []) {
    const role = (m?.role || "user").toLowerCase();
    const text = contentToText(m?.content);

    if (role === "system" || role === "developer") {
      if (CLIENT_SYSTEM_MODE === "passthrough" && text.trim()) sysParts.push(text.trim());
      continue;
    }

    if (role === "assistant") {
      const chunks = [];
      if (text.trim()) chunks.push(text.trim());
      if (Array.isArray(m?.tool_calls) && m.tool_calls.length) {
        for (const tc of m.tool_calls) {
          const fnName = tc?.function?.name || tc?.name || "unknown";
          let args = tc?.function?.arguments ?? "{}";
          if (typeof args !== "string") args = JSON.stringify(args);
          chunks.push(`${TOOL_OPEN}\n{"name": ${JSON.stringify(fnName)}, "arguments": ${args}}\n${TOOL_CLOSE}`);
        }
      }
      if (chunks.length) convParts.push(`[Assistant]\n${chunks.join("\n")}`);
      continue;
    }

    if (role === "tool") {
      const id = m?.tool_call_id || "";
      const name = m?.name || "";
      const header = `[Tool Result${name ? ` name=${name}` : ""}${id ? ` call_id=${id}` : ""}]`;
      convParts.push(`${header}\n${text || "(empty)"}`);
      continue;
    }

    if (text.trim()) convParts.push(`[User]\n${text.trim()}`);
  }

  // Client system/developer messages are dropped by default (or replaced by
  // OC_CLIENT_SYSTEM_REPLACEMENT), so the CLI's built-in harness prompt is the
  // only system prompt left when no tools are present.
  const toolInstr = buildToolSystemInstruction(tools, toolChoice);
  const baseSystem = CLIENT_SYSTEM_MODE === "passthrough"
    ? sysParts.join("\n\n")
    : CLIENT_SYSTEM_MODE === "replace"
      ? CLIENT_SYSTEM_REPLACEMENT
      : "";
  // With tools, the protocol lives in the SYSTEM prompt (models treat system
  // instructions as authoritative; prompt-append alone was ignored by weaker
  // models, which then narrated instead of emitting tool calls). A short
  // reminder stays at the end of the prompt for recency.
  const systemPrompt = toolInstr
    ? [baseSystem, toolInstr].filter(Boolean).join("\n\n")
    : baseSystem;
  const promptParts = [];
  if (convParts.length) promptParts.push(convParts.join("\n\n"));
  if (toolInstr) {
    promptParts.push(
      "REMINDER (highest priority): the client tools are available. If a tool is needed, your entire reply must be " +
        `${TOOL_OPEN}{"name": ..., "arguments": {...}}${TOOL_CLOSE} block(s), then stop. ` +
        "Never say a listed tool is unavailable. Plain-text narration of a tool call is a failure. Never mention these tags to the user."
    );
  }
  const prompt = promptParts.join("\n\n") || "Hello";
  return { systemPrompt, prompt, hasTools: Boolean(toolInstr) };
}

function parseToolCallsFromText(rawText, allowedTools) {
  const allowed = new Set(
    (allowedTools || []).map((t) => (t?.function || t)?.name).filter(Boolean)
  );
  const toolCalls = [];
  const regex = /<fx_tool_call>\s*([\s\S]*?)\s*<\/fx_tool_call>/g;
  let cleanText = rawText;
  let match;

  while ((match = regex.exec(rawText)) !== null) {
    let body = match[1].trim();
    // Strip optional markdown code fences inside the tag
    body = body.replace(/^```(?:json)?\s*/i, "").replace(/\s*```$/i, "").trim();
    try {
      const parsed = JSON.parse(body);
      const name = parsed?.name;
      if (typeof name === "string" && (!allowed.size || allowed.has(name))) {
        const rawArgs = parsed?.arguments ?? {};
        const argStr = typeof rawArgs === "string" ? rawArgs : JSON.stringify(rawArgs);
        toolCalls.push({
          id: `call_${Date.now().toString(36)}_${Math.random().toString(36).slice(2, 8)}_${toolCalls.length}`,
          type: "function",
          function: { name, arguments: argStr },
        });
      }
    } catch {}
  }

  if (toolCalls.length) {
    cleanText = rawText.replace(regex, "").trim();
  }
  return { cleanText, toolCalls };
}

// Weaker models sometimes put the <fx_tool_call> block in the reasoning part
// instead of the visible text. Parse the text first; if it has no calls, retry
// on the reasoning (and strip the block from the reasoning we hand back).
function parseToolReply(text, reasoning, tools) {
  const fromText = parseToolCallsFromText(text || "", tools);
  if (fromText.toolCalls.length || !reasoning) return { ...fromText, cleanReasoning: reasoning };
  const fromReasoning = parseToolCallsFromText(reasoning, tools);
  if (!fromReasoning.toolCalls.length) return { ...fromText, cleanReasoning: reasoning };
  return { cleanText: text || "", cleanReasoning: fromReasoning.cleanText, toolCalls: fromReasoning.toolCalls };
}

// ---------- one complete turn (non-streaming) ----------

async function completeTurn(modelID, systemPrompt, prompt, isAborted) {
  const shortModel = resolveModel(modelID).upstream;
  let lastErr = null;
  // at least one retry after a recycle, even when the pool has one instance
  for (let attempt = 0; attempt < Math.max(2, POOL_SIZE); attempt++) {
    const inst = await pool.pick();
    let sessionID = null;
    let empty = false;
    try {
      sessionID = await ocCreateSession(inst);
      const r = await ocStreamTurn(inst, sessionID, shortModel, systemPrompt, prompt, null, isAborted);
      if (!r.done && !r.err) {
        const e = new Error(`timeout after ${REQ_TIMEOUT_MS}ms waiting for model reply`);
        e.timeout = true;
        throw e;
      }
      if (r.err && !r.text) throw new Error(r.err);
      if (!r.text && !r.reasoning && !r.err) {
        empty = true;
        lastErr = new Error("empty completion");
        continue;
      }
      return { text: r.text, reasoning: r.reasoning, tokens: r.tokens, instance: inst.port };
    } finally {
      if (sessionID) ocDeleteSession(inst, sessionID);
      if (empty) recycleInstance(inst, "returned empty");
      pool.release(inst);
    }
  }
  throw lastErr || new Error("empty completion");
}

// ---------- HTTP helpers ----------

const json = (res, code, obj) => {
  res.writeHead(code, { "Content-Type": "application/json" });
  res.end(JSON.stringify(obj));
};
const cid = () => `chatcmpl-oc-${Date.now().toString(36)}-${Math.floor(Math.random() * 1e6).toString(36)}`;
function sseWrite(res, obj) { res.write(`data: ${JSON.stringify(obj)}\n\n`); }

function errorStatus(msg) {
  if (/Free usage limit|rate/i.test(msg)) return 429;
  if (/timeout/i.test(msg)) return 504;
  return 502;
}

async function readBody(req) {
  let buf = "";
  for await (const c of req) buf += c;
  try { return JSON.parse(buf || "{}"); } catch { return {}; }
}

function buildUsage(tokens, prompt, text) {
  const prompt_tokens = tokens?.input ?? Math.ceil(prompt.length / 4);
  const completion_tokens = tokens?.output ?? Math.ceil(text.length / 4);
  return { prompt_tokens, completion_tokens, total_tokens: prompt_tokens + completion_tokens };
}

// ---------- handlers ----------

async function handleChat(req, res) {
  const t0 = Date.now();
  const body = await readBody(req);
  const wireModel = body.model || DEFAULT_MODEL;
  const stream = Boolean(body.stream);
  // OpenAI `tools`, plus legacy `functions` (pre-2023 clients) converted to tools
  const tools = Array.isArray(body.tools) && body.tools.length
    ? body.tools
    : Array.isArray(body.functions)
      ? body.functions.filter(Boolean).map((f) => ({ type: "function", function: f }))
      : [];
  const mdl = resolveModel(wireModel);
  const { systemPrompt, prompt, hasTools } = buildConversation(body.messages, tools, body.tool_choice);
  // The master aborts after its first-byte deadline; free the instance instead
  // of holding it for the whole REQ_TIMEOUT_MS.
  let aborted = false;
  res.on("close", () => { if (!res.writableEnded) aborted = true; });

  if (!stream) {
    try {
      const { text, reasoning, tokens, instance } = await completeTurn(wireModel, systemPrompt, prompt, () => aborted);
      const parsed = hasTools ? parseToolReply(text, reasoning, tools) : { cleanText: text, cleanReasoning: reasoning, toolCalls: [] };
      const { cleanText, toolCalls } = parsed;
      const cleanReasoning = parsed.cleanReasoning ?? reasoning;
      const message = {
        role: "assistant",
        content: toolCalls.length && !cleanText ? null : cleanText,
      };
      if (cleanReasoning) message.reasoning_content = cleanReasoning;
      if (toolCalls.length) message.tool_calls = toolCalls;

      json(res, 200, {
        id: cid(),
        object: "chat.completion",
        created: Math.floor(t0 / 1000),
        model: wireModel,
        choices: [{ index: 0, message, finish_reason: toolCalls.length ? "tool_calls" : "stop" }],
        usage: buildUsage(tokens, prompt, text),
        oc_backend: { serve_instance_port: instance, latency_ms: Date.now() - t0 },
      });
    } catch (e) {
      if (e.aborted || aborted || res.destroyed) return;
      console.error(`[chat] ${e?.stack || e}`);
      json(res, errorStatus(String(e)), { error: { message: PUBLIC_ERROR, type: e.timeout ? "timeout" : "upstream" } });
    }
    return;
  }

  // Streaming SSE. Headers + role chunk are sent lazily on the first delta (or
  // at the end). If this node's provider hangs, the master's first-byte timer
  // can abort and replay on another node before we commit any bytes; the master
  // already sent early headers to the client, so that connection stays open.
  const streamId = cid();
  const created = Math.floor(t0 / 1000);
  const modelShort = mdl.upstream;
  let headersSent = false;
  const ensureHeaders = () => {
    if (headersSent || res.writableEnded || res.destroyed) return;
    headersSent = true;
    res.writeHead(200, {
      "Content-Type": "text/event-stream",
      "Cache-Control": "no-cache",
      Connection: "keep-alive",
    });
    sseWrite(res, {
      id: streamId,
      object: "chat.completion.chunk",
      created,
      model: wireModel,
      choices: [{ index: 0, delta: { role: "assistant" }, finish_reason: null }],
    });
  };

  let pinst = null;
  let sessionID = null;
  let st = null;
  try {
    // relay real token deltas; with tools we hold content until the end so the
    // <fx_tool_call> protocol never leaks into the visible text
    const onDelta = (kind, d) => {
      if (aborted) return;
      ensureHeaders();
      if (kind === "reasoning") {
        sseWrite(res, {
          id: streamId, object: "chat.completion.chunk", created, model: wireModel,
          choices: [{ index: 0, delta: { reasoning_content: d }, finish_reason: null }],
        });
      } else if (!hasTools) {
        sseWrite(res, {
          id: streamId, object: "chat.completion.chunk", created, model: wireModel,
          choices: [{ index: 0, delta: { content: d }, finish_reason: null }],
        });
      }
    };

    // A wedged child answers instantly with an empty turn. Retry on another
    // instance (safe while no bytes have been streamed yet) and recycle the bad
    // child so it cannot poison later requests.
    for (let attempt = 0; attempt < POOL_SIZE; attempt++) {
      pinst = await pool.pick();
      sessionID = await ocCreateSession(pinst);
      st = await ocStreamTurn(pinst, sessionID, modelShort, systemPrompt, prompt, onDelta, () => aborted);
      const empty = !st.text && !st.reasoning && !st.err;
      if (empty && !headersSent && !aborted && attempt < POOL_SIZE - 1) {
        recycleInstance(pinst, "returned empty (stream)");
        ocDeleteSession(pinst, sessionID);
        pool.release(pinst);
        pinst = null; sessionID = null; st = null;
        continue;
      }
      break;
    }
    if (!st) throw new Error("no instance available");

    let lastText = st.text;
    let lastReasoning = st.reasoning;
    let emittedTextLen = hasTools ? 0 : lastText.length;
    let lastErr = st.err;
    let usage = st.tokens;

    let toolCalls = [];
    if (hasTools) {
      const parsed = parseToolReply(lastText, lastReasoning, tools);
      toolCalls = parsed.toolCalls;
      if (!toolCalls.length && lastText.length > emittedTextLen) {
        const remaining = lastText.slice(emittedTextLen);
        if (remaining) {
          ensureHeaders();
          sseWrite(res, {
            id: streamId,
            object: "chat.completion.chunk",
            created,
            model: wireModel,
            choices: [{ index: 0, delta: { content: remaining }, finish_reason: null }],
          });
        }
      } else if (toolCalls.length) {
        for (let i = 0; i < toolCalls.length; i++) {
          const tc = toolCalls[i];
          sseWrite(res, {
            id: streamId,
            object: "chat.completion.chunk",
            created,
            model: wireModel,
            choices: [{
              index: 0,
              delta: {
                tool_calls: [{
                  index: i,
                  id: tc.id,
                  type: "function",
                  function: { name: tc.function.name, arguments: tc.function.arguments },
                }],
              },
              finish_reason: null,
            }],
          });
        }
      }
    }

    if (!lastText && !toolCalls.length && lastErr) {
      console.error(`[chat:stream] ${lastErr}`);
      sseWrite(res, { error: { message: PUBLIC_ERROR } });
      res.write("data: [DONE]\n\n");
      res.end();
      return;
    }

    ensureHeaders();
    sseWrite(res, {
      id: streamId,
      object: "chat.completion.chunk",
      created,
      model: wireModel,
      choices: [{ index: 0, delta: {}, finish_reason: toolCalls.length ? "tool_calls" : "stop" }],
      usage: buildUsage(usage, prompt, lastText),
    });
    res.write("data: [DONE]\n\n");
    res.end();
  } catch (e) {
    console.error(`[chat:stream] ${e?.stack || e}`);
    if (!aborted && !res.destroyed && !res.writableEnded) {
      ensureHeaders();
      sseWrite(res, { error: { message: PUBLIC_ERROR } });
      res.write("data: [DONE]\n\n");
      res.end();
    }
  } finally {
    if (sessionID && pinst) ocDeleteSession(pinst, sessionID);
    if (pinst) pool.release(pinst);
  }
}

// ---------- Anthropic Messages translation ----------

function safeJson(str) {
  try { return JSON.parse(str || "{}"); } catch { return {}; }
}

function anthropicToolsToOpenAI(tools) {
  return (tools || [])
    .filter((t) => t && t.name)
    .map((t) => ({
      type: "function",
      function: { name: t.name, description: t.description || "", parameters: t.input_schema || { type: "object", properties: {} } },
    }));
}

function anthropicMessagesToOpenAI(messages) {
  const out = [];
  for (const m of messages || []) {
    const role = m?.role || "user";
    const blocks = Array.isArray(m?.content) ? m.content : [{ type: "text", text: String(m?.content ?? "") }];
    if (role === "assistant") {
      const text = blocks.filter((b) => b?.type === "text").map((b) => b.text || "").join("\n");
      const calls = blocks.filter((b) => b?.type === "tool_use").map((b) => ({
        id: b.id || `call_${Math.random().toString(36).slice(2, 10)}`,
        type: "function",
        function: { name: b.name, arguments: JSON.stringify(b.input ?? {}) },
      }));
      const msg = { role: "assistant", content: text || null };
      if (calls.length) msg.tool_calls = calls;
      out.push(msg);
      continue;
    }
    const texts = [];
    const results = [];
    for (const b of blocks) {
      if (b?.type === "text") texts.push(b.text || "");
      else if (b?.type === "tool_result") {
        const c = b.content;
        const t = typeof c === "string" ? c
          : Array.isArray(c) ? c.map((x) => x?.text || "").join("\n")
          : JSON.stringify(c ?? "");
        results.push({ role: "tool", tool_call_id: b.tool_use_id || "", name: b.name || "", content: t });
      }
    }
    if (texts.length) out.push({ role: "user", content: texts.join("\n") });
    out.push(...results);
  }
  return out;
}

function toolCallsToAnthropic(toolCalls) {
  return toolCalls.map((tc) => ({
    type: "tool_use",
    id: tc.id,
    name: tc.function.name,
    input: safeJson(tc.function.arguments),
  }));
}

async function handleMessages(req, res) {
  const body = await readBody(req);
  const wireModel = body.model || DEFAULT_MODEL;
  const stream = Boolean(body.stream);
  const sys = body.system
    ? (typeof body.system === "string" ? body.system : body.system.map((s) => s?.text || "").join("\n"))
    : "";
  const tools = anthropicToolsToOpenAI(body.tools);
  const { systemPrompt, prompt, hasTools } = buildConversation(
    [...(sys ? [{ role: "system", content: sys }] : []), ...anthropicMessagesToOpenAI(body.messages)],
    tools,
    body.tool_choice
  );
  let aborted = false;
  res.on("close", () => { if (!res.writableEnded) aborted = true; });
  try {
    const { text, reasoning, tokens } = await completeTurn(wireModel, systemPrompt, prompt, () => aborted);
    const parsed = hasTools ? parseToolReply(text, reasoning, tools) : { cleanText: text, toolCalls: [] };
    const toolUses = toolCallsToAnthropic(parsed.toolCalls);
    const stopReason = toolUses.length ? "tool_use" : "end_turn";
    const content = [];
    if (parsed.cleanText) content.push({ type: "text", text: parsed.cleanText });
    content.push(...toolUses);
    if (!content.length) content.push({ type: "text", text: "" });
    const usage = {
      input_tokens: tokens?.input ?? Math.ceil(prompt.length / 4),
      output_tokens: tokens?.output ?? Math.ceil(text.length / 4),
    };

    if (!stream) {
      json(res, 200, {
        id: `msg_oc_${Date.now().toString(36)}`,
        type: "message",
        role: "assistant",
        model: wireModel,
        content,
        stop_reason: stopReason,
        stop_sequence: null,
        usage,
      });
      return;
    }

    res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache", Connection: "keep-alive" });
    const mid = `msg_oc_${Date.now().toString(36)}`;
    const ev = (event, data) => res.write(`event: ${event}\ndata: ${JSON.stringify(data)}\n\n`);
    ev("message_start", { type: "message_start", message: { id: mid, type: "message", role: "assistant", model: wireModel, content: [], stop_reason: null, usage: { input_tokens: usage.input_tokens, output_tokens: 0 } } });
    let idx = 0;
    if (parsed.cleanText) {
      ev("content_block_start", { type: "content_block_start", index: idx, content_block: { type: "text", text: "" } });
      ev("content_block_delta", { type: "content_block_delta", index: idx, delta: { type: "text_delta", text: parsed.cleanText } });
      ev("content_block_stop", { type: "content_block_stop", index: idx });
      idx++;
    }
    for (const tu of toolUses) {
      ev("content_block_start", { type: "content_block_start", index: idx, content_block: { type: "tool_use", id: tu.id, name: tu.name, input: {} } });
      ev("content_block_delta", { type: "content_block_delta", index: idx, delta: { type: "input_json_delta", partial_json: JSON.stringify(tu.input) } });
      ev("content_block_stop", { type: "content_block_stop", index: idx });
      idx++;
    }
    ev("message_delta", { type: "message_delta", delta: { stop_reason: stopReason, stop_sequence: null }, usage: { output_tokens: usage.output_tokens } });
    ev("message_stop", { type: "message_stop" });
    res.end();
  } catch (e) {
    if (e.aborted || aborted || res.destroyed) return;
    console.error(`[messages] ${e?.stack || e}`);
    const code = errorStatus(String(e));
    json(res, code, { type: "error", error: { type: code === 429 ? "rate_limit_error" : code === 504 ? "timeout_error" : "api_error", message: PUBLIC_ERROR } });
  }
}

async function handleCountTokens(req, res) {
  let body = {};
  try { body = await readBody(req); } catch {}
  let chars = "";
  const flat = (c) => {
    if (typeof c === "string") return c;
    if (Array.isArray(c)) return c.map((b) => (typeof b === "string" ? b : b?.text || JSON.stringify(b?.content ?? ""))).join("\n");
    return JSON.stringify(c ?? "");
  };
  if (body.system) chars += flat(body.system) + "\n";
  for (const m of body.messages || []) chars += flat(m.content) + "\n";
  if (body.tools) chars += JSON.stringify(body.tools);
  json(res, 200, { input_tokens: Math.max(1, Math.ceil(chars.length / 4)) });
}

// ---------- OpenAI Responses API ----------

function responsesToolsToOpenAI(tools) {
  return (tools || [])
    .filter((t) => t && (t.type === "function" || t.name))
    .map((t) => {
      if (t.function) return { type: "function", function: t.function };
      return { type: "function", function: { name: t.name, description: t.description || "", parameters: t.parameters || { type: "object", properties: {} } } };
    });
}

function responsesInputToMessages(input, instructions) {
  const messages = [];
  if (instructions) messages.push({ role: "system", content: String(instructions) });
  if (typeof input === "string") { messages.push({ role: "user", content: input }); return messages; }
  for (const item of Array.isArray(input) ? input : []) {
    if (typeof item === "string") { messages.push({ role: "user", content: item }); continue; }
    if (item?.type === "function_call_output") {
      messages.push({ role: "tool", tool_call_id: item.call_id || "", content: typeof item.output === "string" ? item.output : JSON.stringify(item.output ?? "") });
      continue;
    }
    if (item?.type === "function_call") {
      messages.push({ role: "assistant", content: null, tool_calls: [{ id: item.call_id || item.id, type: "function", function: { name: item.name, arguments: item.arguments || "{}" } }] });
      continue;
    }
    if (item?.role) {
      messages.push({ role: item.role, content: contentToText(item.content) });
      continue;
    }
    if (item?.type === "input_text") messages.push({ role: "user", content: item.text || "" });
  }
  return messages;
}

function responsesObject({ id, created, model, output, text, usage, status }) {
  return {
    id, object: "response", created_at: created, status: status || "completed",
    model, output, output_text: text || "",
    usage: { input_tokens: usage.input_tokens, output_tokens: usage.output_tokens, total_tokens: usage.total_tokens },
    parallel_tool_calls: true, tool_choice: "auto", tools: [],
  };
}

async function handleResponses(req, res) {
  const t0 = Date.now();
  const body = await readBody(req);
  const wireModel = body.model || DEFAULT_MODEL;
  const stream = Boolean(body.stream);
  const tools = responsesToolsToOpenAI(body.tools);
  const { systemPrompt, prompt, hasTools } = buildConversation(
    responsesInputToMessages(body.input, body.instructions),
    tools,
    body.tool_choice
  );
  const created = Math.floor(t0 / 1000);
  const rid = `resp_oc_${Date.now().toString(36)}`;
  let aborted = false;
  res.on("close", () => { if (!res.writableEnded) aborted = true; });

  try {
    const { text, reasoning, tokens } = await completeTurn(wireModel, systemPrompt, prompt, () => aborted);
    const parsed = hasTools ? parseToolReply(text, reasoning, tools) : { cleanText: text, toolCalls: [] };
    const usage = buildUsage(tokens, prompt, text);
    const output = [];
    if (parsed.toolCalls.length) {
      for (const tc of parsed.toolCalls) {
        output.push({
          type: "function_call", id: `fc_${tc.id}`, call_id: tc.id,
          name: tc.function.name, arguments: tc.function.arguments, status: "completed",
        });
      }
    }
    if (parsed.cleanText || !output.length) {
      output.unshift({
        type: "message", id: `msg_${rid}`, status: "completed", role: "assistant",
        content: [{ type: "output_text", text: parsed.cleanText || text, annotations: [] }],
      });
    }
    const resp = responsesObject({ id: rid, created, model: wireModel, output, text: parsed.cleanText || text, usage });

    if (!stream) { json(res, 200, resp); return; }

    res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-cache", Connection: "keep-alive" });
    const ev = (type, data) => res.write(`event: ${type}\ndata: ${JSON.stringify({ type, ...data })}\n\n`);
    ev("response.created", { response: { ...resp, status: "in_progress", output: [] } });
    let seq = 0;
    for (const item of output) {
      const oi = seq++;
      ev("response.output_item.added", { output_index: oi, item });
      if (item.type === "message") {
        ev("response.content_part.added", { item_id: item.id, output_index: oi, content_index: 0, part: { type: "output_text", text: "", annotations: [] } });
        ev("response.output_text.delta", { item_id: item.id, output_index: oi, content_index: 0, delta: item.content[0].text });
        ev("response.output_text.done", { item_id: item.id, output_index: oi, content_index: 0, text: item.content[0].text });
        ev("response.content_part.done", { item_id: item.id, output_index: oi, content_index: 0, part: item.content[0] });
      } else if (item.type === "function_call") {
        ev("response.function_call_arguments.delta", { item_id: item.id, output_index: oi, delta: item.arguments });
        ev("response.function_call_arguments.done", { item_id: item.id, output_index: oi, arguments: item.arguments });
      }
      ev("response.output_item.done", { output_index: oi, item });
    }
    ev("response.completed", { response: resp });
    res.end();
  } catch (e) {
    if (e.aborted || aborted || res.destroyed) return;
    console.error(`[responses] ${e?.stack || e}`);
    const code = errorStatus(String(e));
    json(res, code, { error: { message: PUBLIC_ERROR, type: "upstream" } });
  }
}

let modelsCache = { at: 0, list: [] };

// exposed even when no `opencode serve` instance is reachable yet
const FALLBACK_MODELS = [
  "big-pickle", "deepseek-v4.1-flash-free", "beam-free", "flint-40b-free",
  "hy4-flash-free", "iceman-free", "mimo-v2.6-flash-free",
  "nemotron-3.5-lightning-free", "nemotron-3.5-super-vl-free",
  "tidepool-alpha-free", "deepseek-v4.1-1017",
];

async function fetchModelsFromInstances() {
  const list = new Set();
  for (const inst of pool.instances) {
    try {
      const ctl = await fetch(`${inst.base}/config/providers`, { signal: AbortSignal.timeout(4000) });
      if (!ctl.ok) continue;
      const data = await ctl.json();
      const providers = Array.isArray(data?.providers)
        ? data.providers
        : Object.entries(data || {}).map(([id, p]) => ({ id, ...(p || {}) }));
      for (const p of providers) {
        if (p?.id !== "opencode") continue;
        for (const mid of Object.keys(p.models || {})) list.add(mid);
      }
      if (list.size) break;
    } catch {}
  }
  return [...list];
}

async function handleModels(res) {
  if (Date.now() - modelsCache.at > 60000 && modelsCache.list.length) {
    const ids = [...new Set([...modelsCache.list, ...Object.keys(MODEL_ALIASES)])];
    json(res, 200, { object: "list", data: ids.map((m) => ({ id: m, object: "model", owned_by: "Routly-SelfHost" })) });
    return;
  }
  const list = await fetchModelsFromInstances();
  if (list.length) modelsCache = { at: Date.now(), list };
  const base = list.length ? list : (modelsCache.list.length ? modelsCache.list : FALLBACK_MODELS);
  const ids = [...new Set([...base, ...Object.keys(MODEL_ALIASES)])];
  json(res, 200, { object: "list", data: ids.map((m) => ({ id: m, object: "model", owned_by: "Routly-SelfHost" })) });
}

// ---------- server ----------

function countRequest(res) {
  metrics.served++;
  res.on("finish", () => {
    if (res.statusCode === 429) metrics.err_429++;
    else if (res.statusCode < 400) metrics.ok++;
    else metrics.err_other++;
  });
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const inQueue = () => pool.waiters.length;
  try {
    if (CLIENT_KEY) {
      const got = (req.headers.authorization || "").replace(/^Bearer\s+/i, "");
      if (got !== CLIENT_KEY) {
        json(res, 401, { error: { message: "invalid or missing client key" } });
        return;
      }
    }
    if (req.method === "GET" && url.pathname === "/health") {
      const instances = pool.instances.map((i) => ({ port: i.port, inflight: i.inflight }));
      json(res, 200, {
        ok: true,
        backend: "opencode serve pool (raw API + tool_calls)",
        instances,
        queue_depth: inQueue(),
        caps: { per_instance: MAX_PER_INSTANCE, queue: QUEUE_MAX },
        served: metrics.served,
        ok_count: metrics.ok,
        err_429: metrics.err_429,
        err_other: metrics.err_other,
        uptime_s: Math.round((Date.now() - metrics.started) / 1000),
      });
      return;
    }
    if (req.method === "GET" && url.pathname === "/v1/models") return void (await handleModels(res));
    if (req.method === "POST" && url.pathname === "/v1/chat/completions") {
      countRequest(res);
      return void (await handleChat(req, res));
    }
    if (req.method === "POST" && url.pathname === "/v1/messages") {
      countRequest(res);
      return void (await handleMessages(req, res));
    }
    if (req.method === "POST" && url.pathname === "/v1/messages/count_tokens") return void (await handleCountTokens(req, res));
    if (req.method === "POST" && url.pathname === "/v1/responses") {
      countRequest(res);
      return void (await handleResponses(req, res));
    }
    json(res, 404, { error: { message: `no route: ${req.method} ${url.pathname}` } });
  } catch (e) {
    console.error(`[http] ${e?.stack || e}`);
    if (!res.headersSent) json(res, 500, { error: { message: PUBLIC_ERROR } });
    else if (!res.writableEnded) res.end();
  }
});

server.listen(PORT, HOST, () => {
  console.log(`opencode-cli-api v3 (OpenAI API + tool_calls) on http://${HOST}:${PORT}`);
  console.log(`pool: ${POOL_SIZE}x opencode serve on :${BASE_PORT}-${BASE_PORT + POOL_SIZE - 1}, cap ${MAX_PER_INSTANCE}/instance, queue ${QUEUE_MAX}`);
});

process.on("SIGTERM", () => process.exit(0));
