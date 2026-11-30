// Boat-side watchdog for t3-boat-sentinel (Node built-ins only, 0 npm deps).
//
// Design (sentinel owns stop/delete, watchdog reports + acts as dead-man safety net):
// 1. Persists `saw-thread` on disk so restarts never forget a chat existed.
// 2. Archive detection (`deleteWhen: "archived" | "archived-or-settled"`):
//    Once >=1 top-level thread existed and ALL top-level threads are archived/deleted
//    (or settled) with no running agents for `archiveGraceSecs`, keeps posting
//    `event: "all-archived"` (including dirty git check) on EVERY tick until sentinel
//    stops/deletes this VM. If sentinel is unreachable past `sleepAfterSecs`, falls back
//    to `boat stop self` so the VM never bills forever.
// 3. Idle detection: reports `event: "idle"` to sentinel (which runs `boat stop`).
//    If sentinel is unreachable or `inspectShell` fails for > `maxUnreachableSecs`,
//    falls back to `boat stop self` as a billing backstop.
//    Hosts without the `boat` CLI (Celesto) have no backstop: the VM keeps running until
//    sentinel is reachable again and stops it. That is logged once, not on every tick.
// 4. NEVER modifies or overwrites any saved snapshot!

import { execFile } from "node:child_process";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { readdir, readFile, readlink } from "node:fs/promises";
import { availableParallelism, homedir } from "node:os";
import { delimiter, join } from "node:path";
import { DatabaseSync } from "node:sqlite";

const HOME = homedir();
const SENTINEL_DIR = join(HOME, ".t3-sentinel");
const CONFIG_PATH = join(SENTINEL_DIR, "watchdog.json");
const SAW_THREAD_PATH = join(SENTINEL_DIR, "saw-thread");
const DB_PATH = join(HOME, ".t3", "userdata", "statev2.sqlite");
const T3_ORIGIN = "http://127.0.0.1:3773";
const TICK_MS = 5_000;
const HEARTBEAT_EVERY_MS = 60_000;
const CPU_BUSY_CORES = 0.5;
const CPU_HOLD_MS = 30 * 60_000;
const MAX_SHELL_FAIL_MS = 20 * 60_000;
const UPSIZE_NOTIFY_RETRY_MS = 15_000;
const DEFAULT_MIN_AVAILABLE_MEM_PCT = 15;
const DEFAULT_MIN_LOAD_PER_CPU = 2.0;
const DEFAULT_HIGH_LOAD_PER_CPU = 3.0;
const DEFAULT_SUSTAIN_SECS = 180;
// Health facts in the heartbeat (observational only: nothing here decides idle, sleep or archive)
const CLK_TCK = 100;
const PAGE_KB = 4;
// The agent's helpers (sh, python3 -> cua-driver, node-MainThread) start within 1 s of it and idle forever
const COMMAND_AFTER_SECS = 60;
const HEALTH_MAX_CHATS = 20;
const HEALTH_MAX_TASKS = 10;
const HEALTH_TOP = 3;
const HEALTH_TIMEOUT_MS = 20_000;
// An older sample (a sleep gap, or heartbeats that did not go out) gives no CPU window
const CPU_WINDOW_MAX_MS = 5 * 60_000;
const LIVE_STATUSES = new Set(["queued", "preparing", "starting", "running", "waiting"]);
const SELF_SETTLED = new Set(["auth_refresh", "dynamic_tool_call"]);
const PERSON_EVENTS = [
  "thread.created",
  "thread.visit-recorded",
  "thread.visited",
  "thread.marked-unread",
  "thread.archived",
  "thread.unarchived",
  "thread.deleted",
  "thread.settled",
  "thread.pinned",
  "thread.unpinned",
  "thread.snoozed",
  "thread.unsnoozed",
];

const config = JSON.parse(readFileSync(CONFIG_PATH, "utf8"));
const log = (...args) => console.log(new Date().toISOString(), "[watchdog]", ...args);
// Lines that would otherwise repeat every tick while sentinel or T3 is down: at most one per key per window
const THROTTLE_MS = 5 * 60_000;
const lastLoggedAt = new Map();
const logThrottled = (key, ...args) => {
  const now = Date.now();
  const last = lastLoggedAt.get(key);
  if (last !== undefined && now - last < THROTTLE_MS) return;
  lastLoggedAt.set(key, now);
  log(...args);
};
// `boat stop self` needs the boat CLI, which only Boat VMs have
const BOAT_BIN = (() => {
  const ascii = join(HOME, ".ascii", "bin", "boat");
  if (existsSync(ascii)) return ascii;
  for (const dir of (process.env.PATH ?? "").split(delimiter)) {
    if (dir && existsSync(join(dir, "boat"))) return join(dir, "boat");
  }
  return null;
})();
let warnedNoBackstop = false;

let everHadTopLevelThread = existsSync(SAW_THREAD_PATH);
let allArchivedSince = null;
let lastActivityAt = Date.now();
let lastUsedAt = Date.now();
let lastTickAt = Date.now();
let lastHeartbeatAt = 0;
let shellFailingSince = null;
let overloadedSince = null;
let upsizeNotified = false;
let lastUpsizeNotifyAttemptAt = 0;
let wasAgentWorking = false;
let procSample = null;
let healthCollection = null;
let eventCursor = null;

const CPU_COUNT = availableParallelism();
let cpuPrev = readCpu();
let cpuLoad = 0;
let baselineOomKill = readOomKill();

function markSawThread() {
  if (!everHadTopLevelThread) {
    everHadTopLevelThread = true;
    try {
      writeFileSync(SAW_THREAD_PATH, new Date().toISOString(), { mode: 0o600 });
    } catch {
      // ignore
    }
  }
}

function readCpu() {
  const fields = readFileSync("/proc/stat", "utf8").split("\n")[0].trim().split(/\s+/).slice(1).map(Number);
  const idle = fields[3] + (fields[4] ?? 0);
  const total = fields.reduce((a, b) => a + b, 0);
  return { busy: total - idle, total };
}

function sampleCpu() {
  const now = readCpu();
  const total = now.total - cpuPrev.total;
  const usage = total > 0 ? ((now.busy - cpuPrev.busy) / total) * CPU_COUNT : 0;
  cpuPrev = now;
  cpuLoad = cpuLoad * 0.8 + usage * 0.2;
}

function readMemInfo() {
  try {
    const text = readFileSync("/proc/meminfo", "utf8");
    const total = /^MemTotal:\s+(\d+)\s+kB/m.exec(text);
    const available = /^MemAvailable:\s+(\d+)\s+kB/m.exec(text);
    if (!total || !available) return null;
    return { totalKb: Number(total[1]), availableKb: Number(available[1]) };
  } catch {
    return null;
  }
}

function readLoadAvg() {
  try {
    const load1 = Number(readFileSync("/proc/loadavg", "utf8").trim().split(/\s+/)[0]);
    return Number.isFinite(load1) ? load1 : null;
  } catch {
    return null;
  }
}

function readOomKill() {
  try {
    const match = /^oom_kill\s+(\d+)$/m.exec(readFileSync("/proc/vmstat", "utf8"));
    return match ? Number(match[1]) : null;
  } catch {
    return null;
  }
}

// Mirror of src/watchdog-overload.ts (this file must stay self-contained inside the VM).
function evaluateOverload(auto, input) {
  const minAvailableMemPct = auto.minAvailableMemPct ?? DEFAULT_MIN_AVAILABLE_MEM_PCT;
  const minLoadPerCpu = auto.minLoadPerCpu ?? DEFAULT_MIN_LOAD_PER_CPU;
  const highLoadPerCpu = auto.highLoadPerCpu ?? Math.max(DEFAULT_HIGH_LOAD_PER_CPU, minLoadPerCpu);
  const sustainSecs = auto.sustainSecs ?? DEFAULT_SUSTAIN_SECS;
  const onOomKill = auto.onOomKill !== false;

  const memAvailPct =
    input.memTotalKb !== null && input.memTotalKb > 0 && input.memAvailableKb !== null
      ? (input.memAvailableKb / input.memTotalKb) * 100
      : null;
  const memAvailMb = input.memAvailableKb !== null ? input.memAvailableKb / 1024 : null;

  let baseline = input.baselineOomKill;
  if (baseline === null && input.oomKill !== null) {
    // The first readable value is the baseline: OOM kills that predate this watchdog never trigger.
    baseline = input.oomKill;
  }
  const oomKillsDelta = input.oomKill !== null && baseline !== null ? input.oomKill - baseline : 0;
  if (onOomKill && oomKillsDelta > 0) {
    return {
      baselineOomKill: baseline,
      overloadedSince: input.overloadedSince,
      memAvailPct,
      memAvailMb,
      pressure: false,
      trigger: {
        reason: "oom-kill",
        detail: {
          reason: "oom-kill",
          oomKillsDelta,
          memAvailPct,
          memAvailMb,
          load1: input.load1,
          cpus: input.cpus,
        },
      },
    };
  }

  const lowMemory = memAvailPct !== null && memAvailPct < minAvailableMemPct;
  const saturatedLoad = input.cpus > 0 && input.load1 !== null && input.load1 >= minLoadPerCpu * input.cpus;
  const highLoad =
    highLoadPerCpu > 0 && input.cpus > 0 && input.load1 !== null && input.load1 >= highLoadPerCpu * input.cpus;
  const lowMemPressure = lowMemory && (saturatedLoad || input.shellFailingSince !== null);
  const pressure = lowMemPressure || highLoad;
  if (!pressure) return { baselineOomKill: baseline, overloadedSince: null, memAvailPct, memAvailMb, pressure, trigger: null };

  const nextOverloadedSince = input.overloadedSince ?? input.now;
  const sustainedMs = input.now - nextOverloadedSince;
  if (sustainedMs < sustainSecs * 1000) {
    return { baselineOomKill: baseline, overloadedSince: nextOverloadedSince, memAvailPct, memAvailMb, pressure, trigger: null };
  }

  const reason =
    lowMemory && input.shellFailingSince !== null
      ? "shell-unresponsive-low-mem"
      : lowMemPressure
        ? "sustained-pressure"
        : "sustained-high-load";
  return {
    baselineOomKill: baseline,
    overloadedSince: nextOverloadedSince,
    memAvailPct,
    memAvailMb,
    pressure,
    trigger: {
      reason,
      detail: {
        reason,
        sustainedSecs: Math.floor(sustainedMs / 1000),
        memAvailPct,
        memAvailMb,
        load1: input.load1,
        cpus: input.cpus,
      },
    },
  };
}

async function checkOverload(now) {
  const auto = config.autoUpsize;
  if (!auto || upsizeNotified) return;
  const mem = readMemInfo();
  const evaluation = evaluateOverload(auto, {
    now,
    cpus: CPU_COUNT,
    memTotalKb: mem?.totalKb ?? null,
    memAvailableKb: mem?.availableKb ?? null,
    load1: readLoadAvg(),
    oomKill: readOomKill(),
    baselineOomKill,
    shellFailingSince,
    overloadedSince,
  });
  baselineOomKill = evaluation.baselineOomKill;
  overloadedSince = evaluation.overloadedSince;
  if (!evaluation.trigger) return;
  if (lastUpsizeNotifyAttemptAt > 0 && now - lastUpsizeNotifyAttemptAt < UPSIZE_NOTIFY_RETRY_MS) return;
  lastUpsizeNotifyAttemptAt = now;
  const ok = await notifySentinel("overloaded", evaluation.trigger.detail);
  if (ok) {
    upsizeNotified = true;
    log(`overload reported to sentinel (${evaluation.trigger.reason}); waiting for upsize stop/resume`);
  } else {
    logThrottled("overloaded-failed", `overload callback failed (${evaluation.trigger.reason}); retrying`);
  }
}

function waitsOnPerson(thread) {
  const req = thread.pendingRuntimeRequest;
  if (!req || req.blocking === false) return false;
  if (SELF_SETTLED.has(req.kind)) return false;
  if (req.userOnly) return false;
  const delegated = thread.lineage?.relationshipToParent === "subagent" || thread.delegatedFrom != null;
  return !(delegated && req.kind === "user_input");
}

function readDbActivity() {
  if (!existsSync(DB_PATH)) return { personActed: false, sawCreatedEvent: false };
  const db = new DatabaseSync(DB_PATH, { readOnly: true });
  try {
    let table = "orchestration_events";
    try {
      const hasV2 = db
        .prepare("SELECT 1 AS ok FROM sqlite_master WHERE type = 'table' AND name = 'orchestration_v2_events'")
        .get();
      if (hasV2?.ok) table = "orchestration_v2_events";
    } catch {
      // fall back to v1 table name
    }

    let sawCreatedEvent = false;
    try {
      const created = db
        .prepare(`SELECT 1 AS ok FROM ${table} WHERE event_type = 'thread.created' LIMIT 1`)
        .get();
      sawCreatedEvent = Boolean(created?.ok);
    } catch {
      // table may not exist yet
    }

    if (eventCursor === null) {
      try {
        eventCursor = db.prepare(`SELECT MAX(sequence) AS s FROM ${table}`).get()?.s ?? 0;
      } catch {
        eventCursor = 0;
      }
      return { personActed: false, sawCreatedEvent };
    }

    try {
      const placeholders = PERSON_EVENTS.map(() => "?").join(",");
      const row = db
        .prepare(
          `SELECT MAX(sequence) AS last, SUM(event_type IN (${placeholders})) AS person
           FROM ${table} WHERE sequence > ?`,
        )
        .get(...PERSON_EVENTS, eventCursor);
      eventCursor = row?.last ?? eventCursor;
      return { personActed: (row?.person ?? 0) > 0, sawCreatedEvent };
    } catch {
      return { personActed: false, sawCreatedEvent };
    }
  } finally {
    db.close();
  }
}

function isThreadSettled(t) {
  if (t.settled === true) return true;
  if (t.settledOverride === "settled") return true;
  if (t.settledOverride === "unsettled") return false;
  return t.settledAt != null;
}

// The thread's background tasks that are work, as `pendingBackgroundTasks` in src/hub-park-guard.ts
// (the Hub's park guard; keep both in step). Tasks left on a cancelled chat with no live run are
// orphans T3 kept on the row with no process behind them: they never keep this VM up.
function pendingBackgroundWork(t) {
  if (t.status === "cancelled" && t.activeRunId == null && t.activityRunStatus == null) return [];
  return t.pendingBackgroundTasks ?? [];
}

// ---- Health facts for the heartbeat ----
// The Hub classifies them (src/hub-vm-health.ts) and only logs: they never change idle, sleep or archive.

// `/proc/<pid>/stat`: comm sits in parentheses and may hold spaces or parentheses itself
function parseProcStat(text) {
  const open = text.indexOf("(");
  const close = text.lastIndexOf(")");
  if (open < 0 || close < open) return null;
  const pid = Number(text.slice(0, open).trim());
  // Fields from 3 (state) on; field n is rest[n - 3]
  const rest = text.slice(close + 1).trim().split(/\s+/);
  const ppid = Number(rest[1]);
  const utime = Number(rest[11]);
  const stime = Number(rest[12]);
  const startTicks = Number(rest[19]);
  const rssPages = Number(rest[21]);
  if (![pid, ppid, utime, stime, startTicks, rssPages].every(Number.isFinite)) return null;
  return {
    pid,
    ppid,
    comm: text.slice(open + 1, close),
    state: rest[0],
    cpuTicks: utime + stime,
    startTicks,
    rssKb: rssPages * PAGE_KB,
    cwd: null,
  };
}

function parsePressure(text) {
  const avg = (kind, window) => {
    const m = new RegExp(`^${kind} .*\\bavg${window}=([\\d.]+)`, "m").exec(text);
    return m ? Number(m[1]) : null;
  };
  const someAvg60 = avg("some", 60);
  const someAvg300 = avg("some", 300);
  if (someAvg60 === null || someAvg300 === null) return null;
  return { someAvg60, someAvg300, fullAvg60: avg("full", 60), fullAvg300: avg("full", 300) };
}

// Mirrored by `redactCommand` in src/hub-vm-health.ts, which re-redacts on the Hub (keep both in step)
const REDACTIONS = [[/\/home\/[^/\s]+\/\.t3\/worktrees\/[^/\s]+\/[^/\s]+(\/|(?=\s|$))/g, "<wt>$1"], [/\b([a-z][a-z0-9+.-]*:\/\/)[^\s/@]+@/gi, "$1<redacted>@"], [/\b(Bearer)\s+\S+/gi, "$1 <redacted>"], [/(--[\w-]*(?:token|secret|password|passwd|key|auth)[\w-]*)(=|\s+)(?!<redacted>)\S+/gi, "$1$2<redacted>"], [/\b([a-z_][\w]*(?:token|secret|password|passwd|key|auth)[\w]*)=(?!<redacted>)\S+/gi, "$1=<redacted>"], [/[A-Za-z0-9+/_=-]{32,}/g, "<redacted>"]];

function redactCommand(cmd) {
  let out = String(cmd).slice(0, 4096);
  for (const [re, replacement] of REDACTIONS) out = out.replace(re, replacement);
  out = out.replace(/\s+/g, " ").trim();
  return out.length > 80 ? `${out.slice(0, 80)}…` : out;
}

function procKey(p) {
  return `${p.pid}:${p.startTicks}`;
}

// CPU seconds a process used since the previous sample; null without one. A process not in it started since.
function procCpuSecs(p, prev) {
  if (!prev) return null;
  const before = prev.byKey.get(procKey(p)) ?? 0;
  return Math.max(0, p.cpuTicks - before) / CLK_TCK;
}

function topEntry(p, prev, uptimeSecs) {
  const cpu = procCpuSecs(p, prev);
  return {
    pid: p.pid,
    comm: p.comm,
    ageSecs: Math.max(0, Math.round(uptimeSecs - p.startTicks / CLK_TCK)),
    cpuSecs: cpu === null ? null : Math.round(cpu * 10) / 10,
    state: p.state,
    rssMb: Math.round(p.rssKb / 1024),
  };
}

// Highest CPU over the window first (total CPU when there is no previous sample)
function rankByCpu(procs, prev, uptimeSecs, n) {
  const score = (p) => (prev ? (procCpuSecs(p, prev) ?? 0) : p.cpuTicks);
  return [...procs].sort((a, b) => score(b) - score(a)).slice(0, n).map((p) => topEntry(p, prev, uptimeSecs));
}

function isoAgeSecs(value, nowMs) {
  const at = typeof value === "string" ? Date.parse(value) : NaN;
  return Number.isFinite(at) ? Math.max(0, Math.round((nowMs - at) / 1000)) : null;
}

/**
 * Per live chat: its row's facts, its background tasks and the commands its agent runs. The agent is
 * the topmost process whose cwd is the row's `worktreePath` (rows sharing a path, or several such
 * processes, leave it unknown). Processes that are ancestors of another live path's processes (the
 * T3 server running in the project root, say) are never an agent. The agent's descendants that
 * started COMMAND_AFTER_SECS or more after it are commands; earlier ones are its helpers.
 */
function buildChatsHealth(liveRows, threads, procs, prev, uptimeSecs, nowMs) {
  const byPid = new Map(procs.map((p) => [p.pid, p]));
  const children = new Map();
  for (const p of procs) {
    if (p.ppid === p.pid) continue;
    const list = children.get(p.ppid);
    if (list) list.push(p);
    else children.set(p.ppid, [p]);
  }
  const rowsByPath = new Map();
  for (const r of liveRows) {
    if (typeof r.worktreePath === "string" && r.worktreePath) rowsByPath.set(r.worktreePath, (rowsByPath.get(r.worktreePath) ?? 0) + 1);
  }
  const notAgent = new Set();
  const atPath = new Map();
  for (const p of procs) {
    if (!p.cwd || !rowsByPath.has(p.cwd)) continue;
    const list = atPath.get(p.cwd);
    if (list) list.push(p);
    else atPath.set(p.cwd, [p]);
    const seen = new Set([p.pid]);
    for (let q = byPid.get(p.ppid); q && !seen.has(q.pid); q = byPid.get(q.ppid)) {
      seen.add(q.pid);
      if (q.cwd && q.cwd !== p.cwd && rowsByPath.has(q.cwd)) notAgent.add(q.pid);
    }
  }
  const descendants = (root) => {
    const out = [];
    const seen = new Set([root.pid]);
    const queue = [...(children.get(root.pid) ?? [])];
    while (queue.length > 0) {
      const p = queue.shift();
      if (seen.has(p.pid)) continue;
      seen.add(p.pid);
      out.push(p);
      queue.push(...(children.get(p.pid) ?? []));
    }
    return out;
  };
  const commandsOf = (row) => {
    const path = typeof row.worktreePath === "string" ? row.worktreePath : "";
    if (!path) return { unknown: "no-worktree" };
    if ((rowsByPath.get(path) ?? 0) > 1) return { unknown: "shared-worktree" };
    const here = atPath.get(path) ?? [];
    if (here.length === 0) return { agentPid: null, agentComm: null, count: 0, dCount: 0, cpuSecs: prev ? 0 : null, top: [] };
    const candidates = here.filter((p) => {
      if (notAgent.has(p.pid)) return false;
      const parent = byPid.get(p.ppid);
      return !(parent && parent.cwd === path && !notAgent.has(parent.pid));
    });
    if (candidates.length !== 1) return { unknown: candidates.length === 0 ? "ambiguous-agent" : "several-agents" };
    const agent = candidates[0];
    const commands = descendants(agent).filter((p) => p.startTicks - agent.startTicks >= COMMAND_AFTER_SECS * CLK_TCK);
    const cpu = prev ? commands.reduce((sum, p) => sum + (procCpuSecs(p, prev) ?? 0), 0) : null;
    return {
      agentPid: agent.pid,
      agentComm: agent.comm,
      count: commands.length,
      dCount: commands.filter((p) => p.state === "D").length,
      cpuSecs: cpu === null ? null : Math.round(cpu * 10) / 10,
      top: rankByCpu(commands, prev, uptimeSecs, HEALTH_TOP),
    };
  };
  const threadById = new Map(threads.map((t) => [t.id, t]));
  const taskOf = (task) => {
    const childThreadId = typeof task.childThreadId === "string" ? task.childThreadId : null;
    const child = childThreadId ? threadById.get(childThreadId) : undefined;
    return {
      id: String(task.taskId ?? "").slice(0, 24),
      kind: typeof task.kind === "string" ? task.kind : null,
      awaited: task.awaited === true,
      childThreadId,
      child: child
        ? {
            status: child.status ?? null,
            activeRun: child.activeRunId != null,
            activityRunStatus: child.activityRunStatus ?? null,
            updatedAgeSecs: isoAgeSecs(child.updatedAt, nowMs),
          }
        : null,
    };
  };
  const chats = liveRows.slice(0, HEALTH_MAX_CHATS).map((r) => ({
    threadId: r.id,
    subagent: r.lineage?.relationshipToParent === "subagent",
    status: r.status ?? null,
    activityRunStatus: r.activityRunStatus ?? null,
    updatedAgeSecs: isoAgeSecs(r.updatedAt, nowMs),
    itemCount: typeof r.itemCount === "number" ? r.itemCount : null,
    blockedOnThreadWait: r.blockedOnThreadWait === true,
    tasks: pendingBackgroundWork(r).slice(0, HEALTH_MAX_TASKS).map(taskOf),
    commands: commandsOf(r),
  }));
  return { chats, chatsOmitted: Math.max(0, liveRows.length - chats.length) };
}

function topProcesses(procs, prev, uptimeSecs, n) {
  return rankByCpu(procs, prev, uptimeSecs, n);
}

function cpuSampleOf(procs, atMs) {
  return { atMs, byKey: new Map(procs.map((p) => [procKey(p), p.cpuTicks])) };
}

// Async reads only: under memory pressure a /proc read can block, and the tick must keep running
async function readProcs() {
  const uptimeSecs = Number((await readFile("/proc/uptime", "utf8")).trim().split(/\s+/)[0]);
  const procs = [];
  for (const name of await readdir("/proc")) {
    if (!/^\d+$/.test(name)) continue;
    let p = null;
    try {
      p = parseProcStat(await readFile(`/proc/${name}/stat`, "utf8"));
    } catch {
      continue; // exited
    }
    if (!p) continue;
    try {
      p.cwd = await readlink(`/proc/${name}/cwd`);
    } catch {
      p.cwd = null; // not ours, or exited
    }
    procs.push(p);
  }
  return { uptimeSecs, procs };
}

// Read only for the few processes reported: `cmdline` takes the target's memory lock
async function readCommandLine(pid, comm) {
  try {
    const raw = (await readFile(`/proc/${pid}/cmdline`, "utf8")).replaceAll("\0", " ").trim();
    return redactCommand(raw || `[${comm}]`);
  } catch {
    return redactCommand(`[${comm}]`);
  }
}

async function readVmFacts() {
  const mem = readMemInfo();
  const load1 = readLoadAvg();
  let io = null;
  try {
    io = parsePressure(await readFile("/proc/pressure/io", "utf8"));
  } catch {
    // no PSI on this kernel
  }
  return {
    cpus: CPU_COUNT,
    load1PerCpu: load1 === null || CPU_COUNT <= 0 ? null : Math.round((load1 / CPU_COUNT) * 100) / 100,
    memAvailPct: mem && mem.totalKb > 0 ? Math.round((mem.availableKb / mem.totalKb) * 1000) / 10 : null,
    io,
  };
}

// `shell` null: T3's shell is unavailable, so VM facts and the top processes VM-wide instead of chats
async function collectHealth(shell, nowMs) {
  const vm = await readVmFacts();
  const { uptimeSecs, procs } = await readProcs();
  const prev = procSample && nowMs - procSample.atMs <= CPU_WINDOW_MAX_MS ? procSample : null;
  procSample = cpuSampleOf(procs, nowMs);
  const windowSecs = prev ? Math.round((nowMs - prev.atMs) / 1000) : null;
  if (!shell) {
    const top = topProcesses(procs, prev, uptimeSecs, HEALTH_TOP);
    for (const t of top) t.cmd = await readCommandLine(t.pid, t.comm);
    return { v: 1, windowSecs, vm, top };
  }
  const { chats, chatsOmitted } = buildChatsHealth(shell.liveRows, shell.threads, procs, prev, uptimeSecs, nowMs);
  for (const chat of chats) {
    for (const t of chat.commands.top ?? []) t.cmd = await readCommandLine(t.pid, t.comm);
  }
  return { v: 1, windowSecs, vm, chats, ...(chatsOmitted > 0 ? { chatsOmitted } : {}) };
}

function withTimeout(promise, ms) {
  let timer;
  return Promise.race([
    promise,
    new Promise((_, reject) => {
      timer = setTimeout(() => reject(new Error(`timed out after ${ms}ms`)), ms);
    }),
  ]).finally(() => clearTimeout(timer));
}

/**
 * The heartbeat, at most once per HEARTBEAT_EVERY_MS and never awaited by the tick. Health facts are
 * best effort: a failed or slow collection sends the heartbeat without them, and a collection still
 * pending (a hung /proc read) is not started again until it settles.
 */
function maybeSendHeartbeat(now, shell) {
  if (now - lastHeartbeatAt < HEARTBEAT_EVERY_MS) return;
  lastHeartbeatAt = now;
  const base = shell
    ? { activeThreads: shell.activeTopLevelCount, liveAgents: shell.liveAgentCount, cpuLoad: Number(cpuLoad.toFixed(2)) }
    : { shellUnavailable: true, cpuLoad: Number(cpuLoad.toFixed(2)) };
  void (async () => {
    let health = null;
    if (!healthCollection) {
      const run = Promise.resolve().then(() => collectHealth(shell, now));
      healthCollection = run;
      const clear = () => {
        if (healthCollection === run) healthCollection = null;
      };
      run.then(clear, clear);
      try {
        health = await withTimeout(run, HEALTH_TIMEOUT_MS);
      } catch (err) {
        logThrottled("health", "health facts unavailable:", err?.message ?? String(err));
      }
    }
    await notifySentinel("heartbeat", health ? { ...base, health } : base);
  })().catch(() => {});
}

async function inspectShell() {
  const res = await fetch(`${T3_ORIGIN}/api/orchestration/shell`, {
    headers: {
      authorization: `Bearer ${config.t3Token}`,
      "x-t3-orchestration-protocol": "2",
    },
    signal: AbortSignal.timeout(10_000),
  });
  if (!res.ok) throw new Error(`shell HTTP ${res.status}`);
  const body = await res.json();
  const threads = Array.isArray(body.threads) ? body.threads : [];

  const includeSettled = config.deleteWhen === "archived-or-settled";
  const activeTopLevel = threads.filter((t) => {
    if (t.lineage?.relationshipToParent === "subagent") return false;
    if (t.archivedAt != null || t.deletedAt != null) return false;
    if (includeSettled && isThreadSettled(t)) return false;
    return true;
  });

  const running = (t) => t.activeRunId != null || t.activityRunStatus != null || LIVE_STATUSES.has(t.status);
  const liveAgents = threads.filter((t) => {
    const hasBg = pendingBackgroundWork(t).some(
      (task) => !(task.taskId?.startsWith("pull-request-watch:") && task.awaited !== true),
    );
    return hasBg || (running(t) && !waitsOnPerson(t));
  });

  const waitingOnPerson = threads.filter((t) => running(t) && waitsOnPerson(t));
  return {
    activeTopLevelCount: activeTopLevel.length,
    liveAgentCount: liveAgents.length,
    waitingOnPersonCount: waitingOnPerson.length,
    threads,
    liveRows: liveAgents,
  };
}

function checkGitDirty() {
  return new Promise((resolve) => {
    const dir = config.projectWorkdir;
    if (!dir || !existsSync(join(dir, ".git"))) return resolve({ dirty: false, unpushed: false });
    execFile("git", ["-C", dir, "status", "--porcelain"], { timeout: 5_000 }, (err, stdout) => {
      const dirty = !err && stdout.trim().length > 0;
      execFile("git", ["-C", dir, "log", "@{u}..", "--oneline"], { timeout: 5_000 }, (err2, stdout2) => {
        const unpushed = !err2 && stdout2.trim().length > 0;
        resolve({ dirty, unpushed });
      });
    });
  });
}

async function notifySentinel(event, detail = {}) {
  if (!config.callbackUrl || !config.watchdogSecret) return false;
  try {
    const res = await fetch(config.callbackUrl, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${config.watchdogSecret}`,
      },
      body: JSON.stringify({
        slot: config.slot,
        sandboxId: config.sandboxId,
        event,
        detail,
        at: new Date().toISOString(),
      }),
      signal: AbortSignal.timeout(15_000),
    });
    return res.ok;
  } catch (err) {
    logThrottled(`callback:${event}`, `callback ${event} failed:`, err.message);
    return false;
  }
}

function stopSelfBackstop(reason) {
  if (!BOAT_BIN) {
    if (!warnedNoBackstop) {
      warnedNoBackstop = true;
      log(`no boat CLI on this host: cannot stop self (${reason}); the VM keeps running until sentinel stops it`);
    }
    return Promise.resolve();
  }
  logThrottled(`backstop:${reason}`, `backstop stopping self (${reason})`);
  return new Promise((resolve) => {
    execFile(BOAT_BIN, ["stop", "self"], { timeout: 60_000 }, (err) => {
      if (err) logThrottled("backstop-failed", "boat stop self failed:", err.message);
      resolve();
    });
  });
}

async function tick() {
  const now = Date.now();
  if (now - lastTickAt > 30_000) {
    log("resumed after sleep gap, resetting idle timer");
    lastActivityAt = now;
    lastUsedAt = now;
    overloadedSince = null;
    procSample = null;
  }
  lastTickAt = now;

  // Check before touching T3's SQLite: memory/CPU pressure can make even local DB reads stall.
  await checkOverload(now);

  sampleCpu();
  const { personActed, sawCreatedEvent } = readDbActivity();
  if (sawCreatedEvent) markSawThread();
  if (personActed) {
    lastActivityAt = now;
    lastUsedAt = now;
  }

  let shell;
  try {
    shell = await inspectShell();
    shellFailingSince = null;
  } catch (err) {
    logThrottled("shell-unavailable", "t3 shell unavailable:", err.message);
    shellFailingSince ??= now;
    // An overloaded VM often freezes T3's SQLite: evaluate memory/load/OOM pressure before returning.
    await checkOverload(now);
    // A saturated VM times this fetch out: keep the heartbeat going, with VM facts instead of chats
    maybeSendHeartbeat(now, null);
    // Billing backstop: if T3 server stays unreachable/incompatible for 20m, stop self
    if (now - shellFailingSince >= MAX_SHELL_FAIL_MS) {
      await notifySentinel("idle", { reason: "t3-unreachable" });
      await stopSelfBackstop("t3-unreachable");
    }
    return;
  }

  await checkOverload(now);

  if (shell.activeTopLevelCount > 0) {
    markSawThread();
    allArchivedSince = null;
  }

  // Periodic heartbeat so sentinel knows VM is healthy and alive
  maybeSendHeartbeat(now, shell);

  const workingNow = shell.liveAgentCount > 0;
  if (wasAgentWorking && !workingNow) {
    const kind = shell.waitingOnPersonCount > 0 ? "needs-input" : "agent-done";
    void notifySentinel(kind, { waitingOnPerson: shell.waitingOnPersonCount });
  }
  wasAgentWorking = workingNow;

  // 1. All chats archived/deleted -> keep notifying sentinel every tick until VM is deleted/stopped
  if (everHadTopLevelThread && shell.activeTopLevelCount === 0 && shell.liveAgentCount === 0) {
    if (allArchivedSince === null) {
      allArchivedSince = now;
      log(`all chats archived/deleted; waiting ${config.archiveGraceSecs}s grace`);
    }
    if (now - allArchivedSince >= config.archiveGraceSecs * 1000) {
      const git = await checkGitDirty();
      const ok = await notifySentinel("all-archived", git);
      // If sentinel is unreachable past sleepAfterSecs, fall back to stopping self so VM never bills forever
      if (!ok && now - allArchivedSince >= config.sleepAfterSecs * 1000) {
        await stopSelfBackstop("all-archived-sentinel-unreachable");
      }
    }
    return;
  }

  // 2. Idle check -> ask sentinel to stop VM (with local backstop if sentinel is unreachable)
  const cpuBusy = cpuLoad > CPU_BUSY_CORES && now - lastUsedAt < CPU_HOLD_MS;
  if (workingNow || cpuBusy) {
    lastActivityAt = now;
    return;
  }

  const idleSecs = (now - lastActivityAt) / 1000;
  if (idleSecs >= config.sleepAfterSecs) {
    logThrottled("idle", `idle for ${Math.round(idleSecs)}s -> requesting sentinel to stop VM`);
    const ok = await notifySentinel("idle", { idleSecs: Math.round(idleSecs) });
    // If sentinel doesn't stop us within 60s (e.g. sentinel offline), stop self as safety net
    if (!ok || idleSecs >= config.sleepAfterSecs + 60) {
      await stopSelfBackstop("idle-backstop");
    }
  }
}

log(`started for slot=${config.slot} sandbox=${config.sandboxId} sleep=${config.sleepAfterSecs}s archiveGrace=${config.archiveGraceSecs}s deleteWhen=${config.deleteWhen}`);
setInterval(() => {
  void tick();
}, TICK_MS);
void tick();
