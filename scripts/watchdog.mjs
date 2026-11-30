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
  if (now - lastHeartbeatAt >= HEARTBEAT_EVERY_MS) {
    lastHeartbeatAt = now;
    void notifySentinel("heartbeat", {
      activeThreads: shell.activeTopLevelCount,
      liveAgents: shell.liveAgentCount,
      cpuLoad: Number(cpuLoad.toFixed(2)),
    });
  }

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
