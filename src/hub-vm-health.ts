/**
 * VM health, phase 1: observational only. The watchdog (`scripts/watchdog.mjs`) sends per-chat and
 * VM facts in its heartbeat; this module classifies them and logs `[vm-health]` lines, and
 * `sentinel_status` shows the result. Nothing here parks, sleeps, stops or notifies: phase 2
 * (warnings) and phase 3 (parking ghosts) wait until these logs have been reviewed for false positives.
 *
 * Facts live in memory only (they hold command lines): never in `state.json`. Missing facts (an old
 * watchdog, a Hub restart, a worktree shared by several chats) are `unknown`, never stuck.
 */
import type { VmHealthThresholds } from "./config.ts";

export type ChatHealthClass = "advancing" | "waiting" | "long-command" | "quiet-command" | "saturated" | "ghost" | "stale" | "unknown";
export type VmHealthClass = "ok" | "saturated" | "shell-unavailable" | "silent" | "unknown";

/** Classes that get an hourly reminder line while they last. `stale` is neutral: logged on transition only. */
const REMINDED = new Set<string>(["quiet-command", "saturated", "ghost", "silent", "shell-unavailable"]);
/** Classes whose end (the chat no longer live) is worth a last line. */
const ENDED_LOGGED = new Set<string>(["quiet-command", "saturated", "ghost", "stale"]);
const LIVE_STATUSES = new Set(["queued", "preparing", "starting", "running", "waiting"]);
const TERMINAL_STATUSES = new Set(["completed", "failed", "cancelled", "interrupted"]);
const MAX_CHATS = 50;
const MAX_TASKS = 20;
const MAX_TOP = 3;

export interface HealthTop {
  comm: string;
  cmd: string;
  ageSecs: number | null;
  cpuSecs: number | null;
  state: string;
  rssMb: number | null;
}
export type HealthCommands =
  | { unknown: string }
  | { agentComm: string | null; count: number; dCount: number; cpuSecs: number | null; top: HealthTop[] };
export interface HealthTask {
  id: string;
  kind: string | null;
  awaited: boolean;
  childThreadId: string | null;
  child: { status: string | null; activeRun: boolean; activityRunStatus: string | null; updatedAgeSecs: number | null } | null;
}
export interface HealthChat {
  threadId: string;
  subagent: boolean;
  status: string | null;
  activityRunStatus: string | null;
  updatedAgeSecs: number | null;
  itemCount: number | null;
  blockedOnThreadWait: boolean;
  tasks: HealthTask[];
  commands: HealthCommands;
}
export interface HealthIo {
  someAvg60: number | null;
  someAvg300: number | null;
  fullAvg60: number | null;
  fullAvg300: number | null;
}
export interface VmHealthFacts {
  shellUnavailable: boolean;
  windowSecs: number | null;
  vm: { cpus: number | null; load1PerCpu: number | null; memAvailPct: number | null; io: HealthIo | null };
  /** Null when the watchdog could not read T3's shell (or sent no chats). */
  chats: HealthChat[] | null;
  /** The top processes VM-wide by CPU, sent when T3's shell is unavailable. */
  top: HealthTop[];
}

// Mirror of `REDACTIONS` / `redactCommand` in scripts/watchdog.mjs (keep both in step). The Hub
// re-redacts every command it logs or shows, whatever the watchdog sent.
const REDACTIONS: Array<[RegExp, string]> = [
  [/\/home\/[^/\s]+\/\.t3\/worktrees\/[^/\s]+\/[^/\s]+(\/|(?=\s|$))/g, "<wt>$1"],
  [/\b([a-z][a-z0-9+.-]*:\/\/)[^\s/@]+@/gi, "$1<redacted>@"],
  [/\b(Bearer)\s+\S+/gi, "$1 <redacted>"],
  [/(--[\w-]*(?:token|secret|password|passwd|key|auth)[\w-]*)(=|\s+)(?!<redacted>)\S+/gi, "$1$2<redacted>"],
  [/\b([a-z_][\w]*(?:token|secret|password|passwd|key|auth)[\w]*)=(?!<redacted>)\S+/gi, "$1=<redacted>"],
  [/[A-Za-z0-9+/_=-]{32,}/g, "<redacted>"],
];

/** A command line safe to log: worktree paths shortened, secrets and long tokens redacted, ~80 chars. */
export function redactCommand(cmd: string): string {
  let out = String(cmd).slice(0, 4096);
  for (const [re, replacement] of REDACTIONS) out = out.replace(re, replacement);
  out = out.replace(/\s+/g, " ").trim();
  return out.length > 80 ? `${out.slice(0, 80)}…` : out;
}

const isObj = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v);
const num = (v: unknown): number | null => (typeof v === "number" && Number.isFinite(v) ? v : null);
const str = (v: unknown, max = 64): string | null => (typeof v === "string" ? v.slice(0, max) : null);

function parseTop(raw: unknown): HealthTop | null {
  if (!isObj(raw)) return null;
  const comm = str(raw.comm, 32) ?? "?";
  return {
    comm,
    cmd: redactCommand(str(raw.cmd, 4096) ?? `[${comm}]`),
    ageSecs: num(raw.ageSecs),
    cpuSecs: num(raw.cpuSecs),
    state: str(raw.state, 2) ?? "?",
    rssMb: num(raw.rssMb),
  };
}
const parseTops = (raw: unknown): HealthTop[] =>
  Array.isArray(raw) ? raw.slice(0, MAX_TOP).map(parseTop).filter((t): t is HealthTop => t !== null) : [];

function parseCommands(raw: unknown): HealthCommands {
  if (!isObj(raw)) return { unknown: "missing" };
  if (typeof raw.unknown === "string") return { unknown: raw.unknown.slice(0, 40) };
  const count = num(raw.count);
  if (count === null) return { unknown: "missing" };
  return { agentComm: str(raw.agentComm, 32), count, dCount: num(raw.dCount) ?? 0, cpuSecs: num(raw.cpuSecs), top: parseTops(raw.top) };
}

function parseTask(raw: unknown): HealthTask | null {
  if (!isObj(raw) || typeof raw.id !== "string") return null;
  const child = isObj(raw.child)
    ? {
        status: str(raw.child.status),
        activeRun: raw.child.activeRun === true,
        activityRunStatus: str(raw.child.activityRunStatus),
        updatedAgeSecs: num(raw.child.updatedAgeSecs),
      }
    : null;
  return { id: raw.id.slice(0, 32), kind: str(raw.kind), awaited: raw.awaited === true, childThreadId: str(raw.childThreadId, 128), child };
}

function parseChat(raw: unknown): HealthChat | null {
  if (!isObj(raw) || typeof raw.threadId !== "string") return null;
  return {
    threadId: raw.threadId.slice(0, 128),
    subagent: raw.subagent === true,
    status: str(raw.status),
    activityRunStatus: str(raw.activityRunStatus),
    updatedAgeSecs: num(raw.updatedAgeSecs),
    itemCount: num(raw.itemCount),
    blockedOnThreadWait: raw.blockedOnThreadWait === true,
    tasks: Array.isArray(raw.tasks) ? raw.tasks.slice(0, MAX_TASKS).map(parseTask).filter((t): t is HealthTask => t !== null) : [],
    commands: parseCommands(raw.commands),
  };
}

/** The `health` facts of a heartbeat's detail, validated, or null when it has none (an old watchdog) or an unknown shape. */
export function parseHeartbeatHealth(detail: unknown): VmHealthFacts | null {
  if (!isObj(detail)) return null;
  const h = detail.health;
  if (!isObj(h) || h.v !== 1 || !isObj(h.vm)) return null;
  const io = isObj(h.vm.io)
    ? { someAvg60: num(h.vm.io.someAvg60), someAvg300: num(h.vm.io.someAvg300), fullAvg60: num(h.vm.io.fullAvg60), fullAvg300: num(h.vm.io.fullAvg300) }
    : null;
  return {
    shellUnavailable: detail.shellUnavailable === true,
    windowSecs: num(h.windowSecs),
    vm: { cpus: num(h.vm.cpus), load1PerCpu: num(h.vm.load1PerCpu), memAvailPct: num(h.vm.memAvailPct), io },
    chats: Array.isArray(h.chats) ? h.chats.slice(0, MAX_CHATS).map(parseChat).filter((c): c is HealthChat => c !== null) : null,
    top: parseTops(h.top),
  };
}

export interface ClassifiedChat {
  threadId: string;
  class: ChatHealthClass;
  reason: string;
  /** `updatedAge` now: as the watchdog reported it plus the time since the heartbeat arrived. */
  noProgressSecs: number | null;
  facts: HealthChat;
}
export interface OrphanChildTask {
  threadId: string;
  taskId: string;
  childThreadId: string;
  childStatus: string | null;
  childAgeSecs: number | null;
}
export interface VmHealthClassification {
  vm: { class: VmHealthClass; reason: string | null; heartbeatAgeSecs: number | null; size: string; atMaxSize: boolean };
  chats: ClassifiedChat[];
  orphanChildTasks: OrphanChildTask[];
}

export interface ClassifyInput {
  facts: VmHealthFacts | null;
  /** When the facts arrived (their ages are as of then). */
  receivedAtMs: number | null;
  lastHeartbeatAtMs: number | null;
  /** False right after a Hub start or while a sleep, wake, destroy or upsize is in flight: no `silent`. */
  checkSilent: boolean;
  sandbox: { size: string; canUpsize: boolean };
  thresholds: VmHealthThresholds;
  nowMs: number;
}

const mins = (secs: number) => Math.round(secs / 60);

function saturation(vm: VmHealthFacts["vm"], t: VmHealthThresholds): string | null {
  const reasons: string[] = [];
  const io = vm.io?.someAvg300 ?? null;
  if (io !== null && io >= t.saturatedIoSomeAvg300) reasons.push(`io some avg300 ${io} >= ${t.saturatedIoSomeAvg300}`);
  if (vm.memAvailPct !== null && vm.memAvailPct <= t.saturatedMemAvailPct) {
    reasons.push(`memory available ${vm.memAvailPct}% <= ${t.saturatedMemAvailPct}%`);
  }
  return reasons.length > 0 ? reasons.join("; ") : null;
}

const childIsLive = (c: NonNullable<HealthTask["child"]>) => c.activeRun || c.activityRunStatus !== null || LIVE_STATUSES.has(c.status ?? "");

/** What the chat waits on (a legitimate wait, never stuck), or null. */
function waitingOn(chat: HealthChat): string | null {
  if (chat.blockedOnThreadWait) return "blockedOnThreadWait";
  for (const task of chat.tasks) {
    if (task.childThreadId) {
      // Not in this VM's shell: it may run in another environment, so it is left alone
      if (!task.child) return `child ${task.childThreadId} is not on this VM`;
      if (childIsLive(task.child)) return `child ${task.childThreadId} is live`;
    }
    if (task.id.startsWith("pull-request-watch:") && task.awaited) return "awaited pull-request-watch";
  }
  return null;
}

function classifyChat(chat: HealthChat, drift: number, windowSecs: number | null, saturated: string | null, t: VmHealthThresholds): Omit<ClassifiedChat, "threadId" | "facts"> {
  if (chat.updatedAgeSecs === null) return { class: "unknown", reason: "no updatedAt", noProgressSecs: null };
  const age = chat.updatedAgeSecs + drift;
  const at = (cls: ChatHealthClass, reason: string) => ({ class: cls, reason, noProgressSecs: age });
  if (age < t.progressStaleMins * 60) return at("advancing", `updated ${mins(age)}m ago`);
  const stale = `no progress ${mins(age)}m`;
  const waiting = waitingOn(chat);
  if (waiting) return at("waiting", waiting);
  if (saturated) return at("saturated", `${stale}; VM saturated: ${saturated}`);
  const c = chat.commands;
  if ("unknown" in c) return at("unknown", `commands unknown: ${c.unknown}`);
  if (c.count > 0) {
    if (c.cpuSecs === null || windowSecs === null || windowSecs <= 0) return at("unknown", "no CPU window yet");
    const pct = (c.cpuSecs / windowSecs) * 100;
    const used = `${stale}; ${c.count} command(s) used ${pct.toFixed(1)}% of a core over ${windowSecs}s`;
    if (pct >= t.quietCpuPct) return at("long-command", used);
    return at(age >= t.quietCommandMins * 60 ? "quiet-command" : "stale", used);
  }
  if (age >= t.ghostMins * 60) return at("ghost", `${stale}; no commands; nothing waited on`);
  return at("stale", `${stale}; no commands`);
}

/** Per-chat and VM classes from one VM's latest facts. Pure. */
export function classifyVmHealth(input: ClassifyInput): VmHealthClassification {
  const { facts, thresholds: t, nowMs } = input;
  const heartbeatAgeSecs = input.lastHeartbeatAtMs === null ? null : Math.max(0, Math.round((nowMs - input.lastHeartbeatAtMs) / 1000));
  const drift = input.receivedAtMs === null ? 0 : Math.max(0, Math.round((nowMs - input.receivedAtMs) / 1000));
  const saturated = facts ? saturation(facts.vm, t) : null;

  let vmClass: VmHealthClass;
  let vmReason: string | null = null;
  if (input.checkSilent && heartbeatAgeSecs !== null && heartbeatAgeSecs >= t.silentMins * 60) {
    vmClass = "silent";
    vmReason = `no heartbeat for ${mins(heartbeatAgeSecs)}m (phase running)`;
  } else if (!facts) {
    vmClass = "unknown";
    vmReason = "no health facts";
  } else if (facts.shellUnavailable) {
    vmClass = "shell-unavailable";
    vmReason = saturated ? `T3 shell unavailable; ${saturated}` : "T3 shell unavailable";
  } else if (saturated) {
    vmClass = "saturated";
    vmReason = saturated;
  } else {
    vmClass = "ok";
  }

  const chats: ClassifiedChat[] = [];
  const orphanChildTasks: OrphanChildTask[] = [];
  for (const chat of facts?.chats ?? []) {
    chats.push({ threadId: chat.threadId, ...classifyChat(chat, drift, facts!.windowSecs, saturated, t), facts: chat });
    for (const task of chat.tasks) {
      const child = task.child;
      if (!task.childThreadId || !child || childIsLive(child) || !TERMINAL_STATUSES.has(child.status ?? "")) continue;
      const childAgeSecs = child.updatedAgeSecs === null ? null : child.updatedAgeSecs + drift;
      if (childAgeSecs === null || childAgeSecs < t.orphanChildMins * 60) continue;
      orphanChildTasks.push({ threadId: chat.threadId, taskId: task.id, childThreadId: task.childThreadId, childStatus: child.status, childAgeSecs });
    }
  }
  return {
    vm: { class: vmClass, reason: vmReason, heartbeatAgeSecs, size: input.sandbox.size, atMaxSize: !input.sandbox.canUpsize },
    chats,
    orphanChildTasks,
  };
}

/** What the monitor needs to know about a Hub sandbox. */
export interface VmHealthSandbox {
  sandboxId: string;
  project: string;
  phase: string;
  size: string;
  /** False at the auto-upsize target size, after an upsize, or without auto-upsize: no more room. */
  canUpsize: boolean;
  lastHeartbeatAt: string | null;
}

interface Tracked {
  cls: string;
  sinceMs: number;
  loggedAtMs: number;
  reason: string | null;
  detail: string;
  /** A different class seen on the latest heartbeats, not yet held for `confirmHeartbeats`. */
  pending: { cls: string; count: number } | null;
}

const fmtNum = (v: number | null, suffix = "") => (v === null ? "-" : `${v}${suffix}`);
const fmtSecs = (v: number | null) => (v === null ? "?" : `${v}s`);

function vmFactsText(facts: VmHealthFacts): string {
  const { vm } = facts;
  const io = vm.io ? `${fmtNum(vm.io.someAvg300)}/${fmtNum(vm.io.fullAvg300)}` : "-";
  const top = facts.shellUnavailable && facts.top.length > 0 ? ` top=${JSON.stringify(facts.top[0]!.cmd)}` : "";
  return `io=${io} mem=${fmtNum(vm.memAvailPct, "%")} load=${fmtNum(vm.load1PerCpu)}/cpu cpus=${fmtNum(vm.cpus)}${top}`;
}

const sandboxText = (sb: VmHealthSandbox) => `size=${sb.size} canUpsize=${sb.canUpsize}`;

function chatFactsText(c: ClassifiedChat, facts: VmHealthFacts, windowSecs: number | null): string {
  const f = c.facts;
  const cm = f.commands;
  const cmds =
    "unknown" in cm
      ? `cmds=unknown(${cm.unknown})`
      : `cmds=${cm.count} D=${cm.dCount} cpu=${fmtSecs(cm.cpuSecs)}/${fmtSecs(windowSecs)} top=${cm.top[0] ? JSON.stringify(cm.top[0].cmd) : "-"}`;
  return (
    `updatedAge=${c.noProgressSecs === null ? "?" : `${mins(c.noProgressSecs)}m`} items=${fmtNum(f.itemCount)} ` +
    `blockedOnThreadWait=${f.blockedOnThreadWait} status=${f.status ?? "-"}/${f.activityRunStatus ?? "-"} subagent=${f.subagent} ` +
    `tasks=${f.tasks.length} ${cmds}`
  );
}

/**
 * Keeps each running VM's latest facts (memory only), logs one `[vm-health]` line per class change
 * of a VM or chat, and at most one reminder per `reminderMins` for those that stay non-OK. `sweep`
 * (on a timer) finds VMs whose heartbeat stopped, which no heartbeat would report.
 */
export class VmHealthMonitor {
  private readonly thresholds: VmHealthThresholds;
  private readonly log: (line: string) => void;
  private readonly startedAtMs: number;
  private readonly latest = new Map<string, { facts: VmHealthFacts | null; receivedAtMs: number }>();
  private readonly vmState = new Map<string, Tracked>();
  private readonly chatState = new Map<string, Map<string, Tracked>>();
  private readonly orphansSeen = new Map<string, Set<string>>();

  constructor(opts: { thresholds: VmHealthThresholds; log?: (line: string) => void; startedAtMs?: number }) {
    this.thresholds = opts.thresholds;
    this.log = opts.log ?? ((line) => console.log(line));
    this.startedAtMs = opts.startedAtMs ?? Date.now();
  }

  /** A heartbeat arrived (its `lastHeartbeatAt` already recorded on `sb`). */
  ingest(sb: VmHealthSandbox, detail: unknown, nowMs: number): void {
    if (sb.phase !== "running") {
      this.forget(sb.sandboxId);
      return;
    }
    const facts = parseHeartbeatHealth(detail);
    const prev = this.latest.get(sb.sandboxId);
    // No health in this one (a collection still pending, or unreadable): the last facts stand for silentMins
    if (!facts && prev?.facts && nowMs - prev.receivedAtMs < this.thresholds.silentMins * 60_000) return;
    this.latest.set(sb.sandboxId, { facts, receivedAtMs: nowMs });
    const out = this.classify(sb, nowMs, false);
    this.transitionVm(sb, out, facts, nowMs, true);
    if (!facts?.chats) return;

    const chats = this.chatState.get(sb.sandboxId) ?? new Map<string, Tracked>();
    this.chatState.set(sb.sandboxId, chats);
    const live = new Set<string>();
    for (const c of out.chats) {
      live.add(c.threadId);
      const detailText = `${chatFactsText(c, facts, facts.windowSecs)} | vm ${vmFactsText(facts)} ${sandboxText(sb)}`;
      this.transition(chats, c.threadId, `chat ${sb.sandboxId}/${c.threadId}`, c.class, c.reason, detailText, nowMs, true);
    }
    for (const [threadId, prev] of chats) {
      if (live.has(threadId)) continue;
      chats.delete(threadId);
      if (ENDED_LOGGED.has(prev.cls)) this.log(`[vm-health] chat ${sb.sandboxId}/${threadId} ${prev.cls} -> ended (no longer live)`);
    }

    const seen = this.orphansSeen.get(sb.sandboxId) ?? new Set<string>();
    const now = new Set<string>();
    for (const o of out.orphanChildTasks) {
      const key = `${o.threadId}|${o.taskId}|${o.childThreadId}`;
      now.add(key);
      if (seen.has(key)) continue;
      this.log(
        `[vm-health] orphanChildTask ${sb.sandboxId}/${o.threadId} task=${o.taskId} child=${o.childThreadId} ` +
          `childStatus=${o.childStatus ?? "-"} childAge=${o.childAgeSecs === null ? "?" : `${mins(o.childAgeSecs)}m`}`,
      );
    }
    this.orphansSeen.set(sb.sandboxId, now);
  }

  /** Periodic: `silent` VMs, reminders for what stays non-OK, and forgetting VMs no longer running. */
  sweep(sandboxes: VmHealthSandbox[], nowMs: number, busy: (sandboxId: string) => boolean): void {
    const running = new Set<string>();
    for (const sb of sandboxes) {
      if (sb.phase !== "running") {
        this.forget(sb.sandboxId);
        continue;
      }
      running.add(sb.sandboxId);
      if (busy(sb.sandboxId)) continue;
      const out = this.classify(sb, nowMs, this.pastGrace(nowMs));
      // Only a heartbeat moves a VM out of silent, or into any other class
      if (out.vm.class === "silent") this.transitionVm(sb, out, this.latest.get(sb.sandboxId)?.facts ?? null, nowMs, false);
      const vm = this.vmState.get(sb.sandboxId);
      if (vm) this.remind(vm, `vm ${sb.sandboxId} (${sb.project})`, nowMs);
      for (const [threadId, chat] of this.chatState.get(sb.sandboxId) ?? []) this.remind(chat, `chat ${sb.sandboxId}/${threadId}`, nowMs);
    }
    for (const id of new Set([...this.latest.keys(), ...this.vmState.keys(), ...this.chatState.keys()])) {
      if (!running.has(id)) this.forget(id);
    }
  }

  /** Drops what is kept for a VM (it stopped, was destroyed, or woke with fresh processes). */
  forget(sandboxId: string): void {
    this.latest.delete(sandboxId);
    this.vmState.delete(sandboxId);
    this.chatState.delete(sandboxId);
    this.orphansSeen.delete(sandboxId);
  }

  /** The `health` section `sentinel_status` shows for a running VM: redacted commands only. */
  status(sb: VmHealthSandbox, nowMs: number, busy: boolean, titleOf?: (threadId: string) => string | null): Record<string, unknown> {
    const entry = this.latest.get(sb.sandboxId);
    const out = this.classify(sb, nowMs, !busy && this.pastGrace(nowMs));
    const facts = entry?.facts ?? null;
    return {
      class: out.vm.class,
      reason: out.vm.reason,
      heartbeatAgeSecs: out.vm.heartbeatAgeSecs,
      shellUnavailable: facts?.shellUnavailable ?? false,
      io: facts?.vm.io ?? null,
      memAvailPct: facts?.vm.memAvailPct ?? null,
      load1PerCpu: facts?.vm.load1PerCpu ?? null,
      cpus: facts?.vm.cpus ?? null,
      size: sb.size,
      canUpsize: sb.canUpsize,
      chats: out.chats.map((c) => ({
        threadId: c.threadId,
        title: titleOf?.(c.threadId) ?? null,
        class: c.class,
        reason: c.reason,
        minsWithoutProgress: c.noProgressSecs === null ? null : mins(c.noProgressSecs),
        topCommand: "unknown" in c.facts.commands ? null : (c.facts.commands.top[0]?.cmd ?? null),
      })),
      orphanChildTasks: out.orphanChildTasks,
    };
  }

  private pastGrace(nowMs: number): boolean {
    return nowMs - this.startedAtMs >= this.thresholds.silentMins * 60_000;
  }

  private classify(sb: VmHealthSandbox, nowMs: number, checkSilent: boolean): VmHealthClassification {
    const entry = this.latest.get(sb.sandboxId);
    const hb = sb.lastHeartbeatAt ? Date.parse(sb.lastHeartbeatAt) : NaN;
    return classifyVmHealth({
      facts: entry?.facts ?? null,
      receivedAtMs: entry?.receivedAtMs ?? null,
      lastHeartbeatAtMs: Number.isFinite(hb) ? hb : null,
      checkSilent,
      sandbox: { size: sb.size, canUpsize: sb.canUpsize },
      thresholds: this.thresholds,
      nowMs,
    });
  }

  private transitionVm(sb: VmHealthSandbox, out: VmHealthClassification, facts: VmHealthFacts | null, nowMs: number, confirm: boolean): void {
    const age = out.vm.heartbeatAgeSecs === null ? "?" : `${mins(out.vm.heartbeatAgeSecs)}m`;
    const detail = `heartbeatAge=${age}${facts ? ` ${vmFactsText(facts)}` : ""} ${sandboxText(sb)}`;
    this.transition(this.vmState, sb.sandboxId, `vm ${sb.sandboxId} (${sb.project})`, out.vm.class, out.vm.reason, detail, nowMs, confirm);
  }

  /**
   * Logs a change of class. With `confirm` (heartbeats), a change replaces the logged class only once
   * it held on `confirmHeartbeats` heartbeats in a row; the first sighting, and leaving `silent`
   * (a heartbeat came back), are logged at once.
   */
  private transition(
    map: Map<string, Tracked>,
    key: string,
    label: string,
    cls: string,
    reason: string | null,
    detail: string,
    nowMs: number,
    confirm: boolean,
  ): void {
    const prev = map.get(key);
    if (prev && prev.cls === cls) {
      prev.reason = reason;
      prev.detail = detail;
      prev.pending = null;
      return;
    }
    if (prev && confirm && prev.cls !== "silent") {
      prev.pending = prev.pending?.cls === cls ? { cls, count: prev.pending.count + 1 } : { cls, count: 1 };
      if (prev.pending.count < this.thresholds.confirmHeartbeats) return;
    }
    map.set(key, { cls, sinceMs: nowMs, loggedAtMs: nowMs, reason, detail, pending: null });
    this.log(`[vm-health] ${label} ${prev?.cls ?? "new"} -> ${cls}${reason ? `: ${reason}` : ""} | ${detail}`);
  }

  private remind(state: Tracked, label: string, nowMs: number): void {
    if (!REMINDED.has(state.cls)) return;
    if (nowMs - state.loggedAtMs < this.thresholds.reminderMins * 60_000) return;
    state.loggedAtMs = nowMs;
    this.log(`[vm-health] ${label} still ${state.cls} for ${mins((nowMs - state.sinceMs) / 1000)}m${state.reason ? `: ${state.reason}` : ""} | ${state.detail}`);
  }
}
