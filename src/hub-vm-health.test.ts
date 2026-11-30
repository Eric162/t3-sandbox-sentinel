import { describe, expect, test } from "bun:test";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { DEFAULT_VM_HEALTH_THRESHOLDS as T, loadConfig, resolveVmHealthThresholds } from "./config.ts";
import {
  classifyVmHealth,
  parseHeartbeatHealth,
  redactCommand,
  VmHealthMonitor,
  type VmHealthFacts,
  type VmHealthSandbox,
} from "./hub-vm-health.ts";
import { loadWatchdogDeclarations } from "./testing/watchdog-script.ts";

/**
 * The Hub's VM health classes, from the heartbeat facts `scripts/watchdog.mjs` sends. Fixtures are
 * read-only scans of prod VMs on 2026-11-30, about 17:40-17:55 UTC. Observational only.
 */

const NOW = Date.parse("2026-11-30T17:45:00Z");
const MIN = 60;

type Chat = Record<string, unknown>;
const chat = (threadId: string, o: Record<string, unknown> = {}): Chat => ({
  threadId,
  subagent: false,
  status: "running",
  activityRunStatus: "running",
  updatedAgeSecs: 0,
  itemCount: 40,
  blockedOnThreadWait: false,
  tasks: [],
  commands: { agentPid: 100, agentComm: "claude", count: 0, dCount: 0, cpuSecs: 0, top: [] },
  ...o,
});
const cmds = (count: number, cpuSecs: number | null, o: Record<string, unknown> = {}) => ({
  agentPid: 100,
  agentComm: "claude",
  count,
  dCount: 0,
  cpuSecs,
  top: count > 0 ? [{ pid: 200, comm: "bun", cmd: "bun test --no-orphans --coverage", ageSecs: 7800, cpuSecs, state: "S", rssMb: 900 }] : [],
  ...o,
});
const task = (id: string, o: Record<string, unknown> = {}) => ({ id, kind: null, awaited: false, childThreadId: null, child: null, ...o });
const vm = (o: Record<string, unknown> = {}) => ({
  cpus: 8,
  load1PerCpu: 0.5,
  memAvailPct: 60,
  io: { someAvg60: 2, someAvg300: 1.5, fullAvg60: 1, fullAvg300: 0.5 },
  ...o,
});
const heartbeat = (chats: Chat[] | null, o: Record<string, unknown> = {}) => ({
  activeThreads: 1,
  liveAgents: chats?.length ?? 0,
  cpuLoad: 1,
  health: { v: 1, windowSecs: 60, vm: vm(), ...(chats ? { chats } : {}), ...o },
});
const facts = (chats: Chat[] | null, o: Record<string, unknown> = {}, detail: Record<string, unknown> = {}): VmHealthFacts => {
  const parsed = parseHeartbeatHealth({ ...heartbeat(chats, o), ...detail });
  if (!parsed) throw new Error("fixture did not parse");
  return parsed;
};
const sandbox = { size: "large", canUpsize: true };
const classify = (f: VmHealthFacts | null, o: Partial<Parameters<typeof classifyVmHealth>[0]> = {}) =>
  classifyVmHealth({ facts: f, receivedAtMs: NOW, lastHeartbeatAtMs: NOW, checkSilent: true, sandbox, thresholds: T, nowMs: NOW, ...o });
const classOf = (f: VmHealthFacts, threadId: string) => classify(f).chats.find((c) => c.threadId === threadId)!;

describe("classifyVmHealth: prod fixtures", () => {
  test("saturated xlarge VM: the stale subagent under the verify tree is saturated (IO), its parent and a blocked chat wait", () => {
    const f = facts(
      [
        chat("sub9", {
          subagent: true,
          updatedAgeSecs: 119 * MIN,
          commands: cmds(9, 24, { agentComm: "devin", dCount: 6 }),
        }),
        chat("parent", {
          updatedAgeSecs: 118 * MIN,
          tasks: [task("turn-item-77", { kind: "subagent", childThreadId: "sub9", child: { status: "running", activeRun: false, activityRunStatus: "running", updatedAgeSecs: 119 * MIN } })],
          commands: cmds(0, 0),
        }),
        chat("blocked", { updatedAgeSecs: 118 * MIN, blockedOnThreadWait: true, commands: { unknown: "shared-worktree" } }),
      ],
      { vm: vm({ cpus: 16, load1PerCpu: 3.9, memAvailPct: 10.6, io: { someAvg60: 99, someAvg300: 98.7, fullAvg60: 83, fullAvg300: 82 } }) },
    );
    const out = classify(f, { sandbox: { size: "xlarge", canUpsize: false } });
    expect(out.vm).toMatchObject({ class: "saturated", atMaxSize: true });
    // 3.4 GB of 32 GB is 10.6 %: the memory rule (<= 10 %) does not fire, IO pressure does
    expect(out.vm.reason).toBe("io some avg300 98.7 >= 80");
    expect(out.chats.map((c) => [c.threadId, c.class])).toEqual([
      ["sub9", "saturated"],
      ["parent", "waiting"],
      ["blocked", "waiting"],
    ]);
    expect(out.chats[0]!.reason).toContain("io some avg300 98.7");
    expect(out.chats[1]!.reason).toBe("child sub9 is live");
  });

  test("the same VM after the verify tree was killed: rows move again, nothing is flagged", () => {
    const f = facts(
      [chat("sub9", { subagent: true, updatedAgeSecs: 0 }), chat("parent", { updatedAgeSecs: 2 * MIN }), chat("blocked", { updatedAgeSecs: 1 * MIN })],
      { vm: vm({ cpus: 16, load1PerCpu: 1.2, memAvailPct: 70, io: { someAvg60: 20, someAvg300: 60, fullAvg60: 10, fullAvg300: 40 } }) },
    );
    const out = classify(f, { sandbox: { size: "xlarge", canUpsize: false } });
    expect(out.vm.class).toBe("ok");
    expect(out.chats.every((c) => c.class === "advancing")).toBe(true);
  });

  test("healthy busy VM: four chats updated 0-8 min ago with commands in D state are advancing", () => {
    const f = facts(
      [0, 3, 5, 8].map((m, i) => chat(`busy${i}`, { updatedAgeSecs: m * MIN, commands: cmds(10, 120, { dCount: 4 }) })),
      { vm: vm({ load1PerCpu: 23 / 8 }) },
    );
    const out = classify(f);
    expect(out.vm.class).toBe("ok");
    expect(out.chats.map((c) => c.class)).toEqual(["advancing", "advancing", "advancing", "advancing"]);
  });

  test("long run with no commands: running 154 min with a fresh row is advancing, not flagged on CPU", () => {
    const f = facts([chat("long", { updatedAgeSecs: 0, commands: cmds(0, 0) })], { vm: vm({ load1PerCpu: 0.18 / 8 }) });
    expect(classOf(f, "long")).toMatchObject({ class: "advancing" });
  });
});

describe("classifyVmHealth: rules", () => {
  test("commands: CPU over the window is long-command; ~0 CPU is quiet-command only after quietCommandMins", () => {
    expect(classOf(facts([chat("c", { updatedAgeSecs: 200 * MIN, commands: cmds(1, 30) })]), "c").class).toBe("long-command");
    expect(classOf(facts([chat("c", { updatedAgeSecs: 200 * MIN, commands: cmds(1, 0) })]), "c")).toMatchObject({
      class: "quiet-command",
      reason: "no progress 200m; 1 command(s) used 0.0% of a core over 60s",
    });
    // Between progressStaleMins and quietCommandMins: neutral, never reminded
    expect(classOf(facts([chat("c", { updatedAgeSecs: 60 * MIN, commands: cmds(1, 0) })]), "c").class).toBe("stale");
    // 1 % of a core over 60 s is 0.6 s
    expect(classOf(facts([chat("c", { updatedAgeSecs: 200 * MIN, commands: cmds(1, 0.5) })]), "c").class).toBe("quiet-command");
    expect(classOf(facts([chat("c", { updatedAgeSecs: 200 * MIN, commands: cmds(1, 0.6) })]), "c").class).toBe("long-command");
  });

  test("no commands: ghost only after ghostMins and when nothing is waited on", () => {
    expect(classOf(facts([chat("g", { updatedAgeSecs: 181 * MIN })]), "g")).toMatchObject({ class: "ghost", reason: "no progress 181m; no commands; nothing waited on" });
    expect(classOf(facts([chat("g", { updatedAgeSecs: 150 * MIN })]), "g").class).toBe("stale");
    const waitingOn = (t: Record<string, unknown>) => classOf(facts([chat("g", { updatedAgeSecs: 300 * MIN, tasks: [t] })]), "g");
    // A child in another environment is unknown: left alone
    expect(waitingOn(task("call_1", { childThreadId: "elsewhere" }))).toMatchObject({ class: "waiting", reason: "child elsewhere is not on this VM" });
    expect(waitingOn(task("pull-request-watch:o/r#1", { awaited: true }))).toMatchObject({ class: "waiting", reason: "awaited pull-request-watch" });
    expect(waitingOn(task("pull-request-watch:o/r#1")).class).toBe("ghost");
    expect(waitingOn(task("exec:0#32f2")).class).toBe("ghost");
  });

  test("a saturated VM flags stale chats as saturated whatever their commands, not fresh ones", () => {
    const hot = { vm: vm({ memAvailPct: 8, io: null }) };
    const out = classify(
      facts([chat("a", { updatedAgeSecs: 31 * MIN, commands: { unknown: "shared-worktree" } }), chat("b", { updatedAgeSecs: 29 * MIN })], hot),
    );
    expect(out.vm).toMatchObject({ class: "saturated", reason: "memory available 8% <= 10%" });
    expect(out.chats.map((c) => c.class)).toEqual(["saturated", "advancing"]);
  });

  test("missing facts are unknown, never stuck", () => {
    const stale = 500 * MIN;
    expect(classOf(facts([chat("u", { updatedAgeSecs: stale, commands: { unknown: "shared-worktree" } })]), "u")).toMatchObject({
      class: "unknown",
      reason: "commands unknown: shared-worktree",
    });
    expect(classOf(facts([chat("u", { updatedAgeSecs: stale, commands: cmds(2, null) })]), "u")).toMatchObject({ class: "unknown", reason: "no CPU window yet" });
    expect(classOf(facts([chat("u", { updatedAgeSecs: stale, commands: cmds(2, 0) })], { windowSecs: null }), "u").class).toBe("unknown");
    expect(classOf(facts([chat("u", { updatedAgeSecs: null })]), "u")).toMatchObject({ class: "unknown", reason: "no updatedAt" });
    // Old watchdog (no health) or nothing since the Hub started
    expect(classify(null)).toMatchObject({ vm: { class: "unknown", reason: "no health facts" }, chats: [] });
  });

  test("ages advance from when the heartbeat arrived", () => {
    const f = facts([chat("d", { updatedAgeSecs: 25 * MIN })]);
    expect(classify(f, { receivedAtMs: NOW - 10 * 60_000 }).chats[0]).toMatchObject({ class: "stale", noProgressSecs: 35 * MIN });
  });

  test("VM: silent when the heartbeat is old (unless the caller says not to check), shell-unavailable when the watchdog says so", () => {
    expect(classify(facts([]), { lastHeartbeatAtMs: NOW - 6 * 60_000 }).vm).toMatchObject({ class: "silent", heartbeatAgeSecs: 360 });
    expect(classify(facts([]), { lastHeartbeatAtMs: NOW - 6 * 60_000, checkSilent: false }).vm.class).toBe("ok");
    expect(classify(null, { lastHeartbeatAtMs: NOW - 6 * 60_000 }).vm.class).toBe("silent");
    const down = facts(null, { top: [{ pid: 1, comm: "bun", cmd: "bun test", ageSecs: 10, cpuSecs: 50, state: "D", rssMb: 7000 }] }, { shellUnavailable: true });
    expect(classify(down)).toMatchObject({ vm: { class: "shell-unavailable" }, chats: [] });
  });

  test("orphanChildTask: a child terminal in the local shell for orphanChildMins or more", () => {
    const child = (status: string, ageMins: number, o: Record<string, unknown> = {}) =>
      task("turn-item-1", { childThreadId: "kid", child: { status, activeRun: false, activityRunStatus: null, updatedAgeSecs: ageMins * MIN, ...o } });
    const orphans = (t: Record<string, unknown>) => classify(facts([chat("p", { updatedAgeSecs: 200 * MIN, tasks: [t] })])).orphanChildTasks;
    expect(orphans(child("completed", 20))).toEqual([{ threadId: "p", taskId: "turn-item-1", childThreadId: "kid", childStatus: "completed", childAgeSecs: 20 * MIN }]);
    for (const s of ["failed", "cancelled", "interrupted"]) expect(orphans(child(s, 15))).toHaveLength(1);
    expect(orphans(child("completed", 14))).toEqual([]);
    expect(orphans(child("completed", 20, { activityRunStatus: "running" }))).toEqual([]);
    expect(orphans(child("completed", 20, { activeRun: true }))).toEqual([]);
    expect(orphans(child("idle", 20))).toEqual([]);
    // A terminal child is not something the parent waits on
    expect(classOf(facts([chat("p", { updatedAgeSecs: 200 * MIN, tasks: [child("completed", 20)] })]), "p").class).toBe("ghost");
  });
});

describe("parseHeartbeatHealth", () => {
  test("rejects shapes it does not know, so the caller keeps going", () => {
    expect(parseHeartbeatHealth(undefined)).toBeNull();
    expect(parseHeartbeatHealth({ activeThreads: 1 })).toBeNull();
    expect(parseHeartbeatHealth({ health: "x" })).toBeNull();
    expect(parseHeartbeatHealth({ health: { v: 2, vm: vm() } })).toBeNull();
    expect(parseHeartbeatHealth({ health: { v: 1 } })).toBeNull();
    const odd = parseHeartbeatHealth({ health: { v: 1, vm: { cpus: "8" }, chats: [5, { threadId: 7 }, chat("ok")] } })!;
    expect(odd.vm).toEqual({ cpus: null, load1PerCpu: null, memAvailPct: null, io: null });
    expect(odd.chats!.map((c) => c.threadId)).toEqual(["ok"]);
  });

  test("re-redacts commands on the Hub", () => {
    const f = parseHeartbeatHealth(
      heartbeat([chat("c", { commands: cmds(1, 1, { top: [{ pid: 1, comm: "gh", cmd: "gh auth login --token ghp_raw", ageSecs: 1, cpuSecs: 1, state: "S", rssMb: 1 }] }) })]),
    )!;
    const c = f.chats![0]!.commands;
    expect("unknown" in c ? null : c.top[0]!.cmd).toBe("gh auth login --token <redacted>");
  });

  test("redactCommand matches the watchdog's copy", () => {
    const wd = loadWatchdogDeclarations<{ redactCommand: (s: string) => string }>(["REDACTIONS", "redactCommand"]);
    const cases = [
      "node /home/user/.t3/worktrees/zumith-v2/t3-ab12cd/node_modules/.bin/vitest run",
      "git -C /home/user/.t3/worktrees/zumith-v2/t3-ab12cd status",
      "curl -H Authorization: Bearer sk-live.abc https://bob:pw@api.x.dev/v1",
      "gh auth login --token ghp_short --password=hunter2 --api-key k",
      "GITHUB_TOKEN=abc ./run 0123456789abcdef0123456789abcdef01234567",
      `bun test ${"x/".repeat(40)} --secret s`,
      "a   b\tc",
    ];
    for (const c of cases) expect(redactCommand(c)).toBe(wd.redactCommand(c));
  });
});

describe("VmHealthMonitor", () => {
  const sb = (o: Partial<VmHealthSandbox> = {}): VmHealthSandbox => ({
    sandboxId: "sb-1",
    project: "my-app",
    phase: "running",
    size: "large",
    canUpsize: true,
    lastHeartbeatAt: new Date(NOW).toISOString(),
    ...o,
  });
  const monitor = (startedAtMs = NOW - 3600_000) => {
    const lines: string[] = [];
    const m = new VmHealthMonitor({ thresholds: T, log: (l) => lines.push(l), startedAtMs });
    return { m, lines };
  };

  test("one line per class transition, with the raw facts; none for a repeat", () => {
    const { m, lines } = monitor();
    m.ingest(sb(), heartbeat([chat("g", { updatedAgeSecs: 150 * MIN })]), NOW);
    expect(lines).toHaveLength(2);
    expect(lines[0]).toStartWith("[vm-health] vm sb-1 (my-app) new -> ok");
    expect(lines[1]).toStartWith("[vm-health] chat sb-1/g new -> stale: no progress 150m");
    m.ingest(sb(), heartbeat([chat("g", { updatedAgeSecs: 151 * MIN })]), NOW + 60_000);
    expect(lines).toHaveLength(2);

    // A new class must hold on two heartbeats in a row before it is logged
    m.ingest(sb(), heartbeat([chat("g", { updatedAgeSecs: 180 * MIN })]), NOW + 30 * 60_000);
    expect(lines).toHaveLength(2);
    m.ingest(sb(), heartbeat([chat("g", { updatedAgeSecs: 181 * MIN })]), NOW + 31 * 60_000);
    expect(lines).toHaveLength(3);
    expect(lines[2]).toBe(
      "[vm-health] chat sb-1/g stale -> ghost: no progress 181m; no commands; nothing waited on" +
        " | updatedAge=181m items=40 blockedOnThreadWait=false status=running/running subagent=false tasks=0 cmds=0 D=0 cpu=0s/60s top=-" +
        " | vm io=1.5/0.5 mem=60% load=0.5/cpu cpus=8 size=large canUpsize=true",
    );
  });

  test("no flapping: a chat whose CPU hovers at the threshold keeps its class until another one holds", () => {
    const { m, lines } = monitor();
    const beat = (cpu: number, i: number) => m.ingest(sb(), heartbeat([chat("q", { updatedAgeSecs: 200 * MIN + i * 60, commands: cmds(1, cpu) })]), NOW + i * 60_000);
    beat(0.5, 0);
    expect(lines.at(-1)).toStartWith("[vm-health] chat sb-1/q new -> quiet-command");
    lines.length = 0;
    [0.7, 0.5, 0.7, 0.5, 0.7, 0.5].forEach((cpu, i) => beat(cpu, i + 1));
    expect(lines).toEqual([]);
    beat(0.7, 7);
    beat(0.7, 8);
    expect(lines).toHaveLength(1);
    expect(lines[0]).toStartWith("[vm-health] chat sb-1/q quiet-command -> long-command");
  });

  test("a heartbeat without health (a collection still pending) keeps the last facts for silentMins", () => {
    const { m, lines } = monitor();
    const hot = heartbeat([], { vm: vm({ io: { someAvg60: 99, someAvg300: 98.7, fullAvg60: 83, fullAvg300: 82 } }) });
    const bare = { activeThreads: 1, liveAgents: 1, cpuLoad: 9 };
    m.ingest(sb(), hot, NOW);
    expect(lines).toHaveLength(1);
    m.ingest(sb(), bare, NOW + 60_000);
    m.ingest(sb(), hot, NOW + 120_000);
    m.ingest(sb(), bare, NOW + 180_000);
    expect(lines).toHaveLength(1);
    expect(m.status(sb({ lastHeartbeatAt: new Date(NOW + 180_000).toISOString() }), NOW + 180_000, false)).toMatchObject({ class: "saturated" });
    // Older than silentMins, the facts are gone
    m.ingest(sb(), bare, NOW + 7 * 60_000);
    expect(m.status(sb({ lastHeartbeatAt: new Date(NOW + 7 * 60_000).toISOString() }), NOW + 7 * 60_000, false)).toMatchObject({ class: "unknown" });
  });

  test("a non-OK chat gets at most one reminder per reminderMins; an ended one gets a last line", () => {
    const { m, lines } = monitor();
    m.ingest(sb(), heartbeat([chat("q", { updatedAgeSecs: 200 * MIN, commands: cmds(1, 0) })]), NOW);
    lines.length = 0;
    m.sweep([sb({ lastHeartbeatAt: new Date(NOW + 30 * 60_000).toISOString() })], NOW + 30 * 60_000, () => false);
    expect(lines).toEqual([]);
    m.sweep([sb({ lastHeartbeatAt: new Date(NOW + 60 * 60_000).toISOString() })], NOW + 60 * 60_000, () => false);
    expect(lines).toHaveLength(1);
    expect(lines[0]).toStartWith("[vm-health] chat sb-1/q still quiet-command for 60m:");
    expect(lines[0]).toContain('top="bun test --no-orphans --coverage"');
    m.sweep([sb({ lastHeartbeatAt: new Date(NOW + 61 * 60_000).toISOString() })], NOW + 61 * 60_000, () => false);
    expect(lines).toHaveLength(1);

    m.ingest(sb(), heartbeat([]), NOW + 62 * 60_000);
    expect(lines.at(-1)).toBe("[vm-health] chat sb-1/q quiet-command -> ended (no longer live)");
  });

  test("silent comes from the sweep, after a grace from Hub start, and never while the VM is busy", () => {
    const late = sb({ lastHeartbeatAt: new Date(NOW - 6 * 60_000).toISOString() });
    const fresh = monitor(NOW - 60_000);
    fresh.m.sweep([late], NOW, () => false);
    expect(fresh.lines).toEqual([]);

    const { m, lines } = monitor();
    m.sweep([late], NOW, () => true);
    expect(lines).toEqual([]);
    m.sweep([late], NOW, () => false);
    expect(lines).toEqual(["[vm-health] vm sb-1 (my-app) new -> silent: no heartbeat for 6m (phase running) | heartbeatAge=6m size=large canUpsize=true"]);
    expect(m.status(late, NOW, false)).toMatchObject({ class: "silent", heartbeatAgeSecs: 360 });
  });

  test("forgets a VM that left running or woke; old watchdogs stay unknown", () => {
    const { m, lines } = monitor();
    m.ingest(sb(), heartbeat([chat("g", { updatedAgeSecs: 200 * MIN })]), NOW);
    expect(m.status(sb(), NOW, false)).toMatchObject({ class: "ok", chats: [{ threadId: "g", class: "ghost" }] });
    m.sweep([sb({ phase: "sleeping" })], NOW, () => false);
    expect(m.status(sb(), NOW, false)).toMatchObject({ class: "unknown", chats: [] });

    m.ingest(sb(), heartbeat([chat("g", { updatedAgeSecs: 200 * MIN })]), NOW);
    m.forget("sb-1");
    expect(m.status(sb(), NOW, false)).toMatchObject({ class: "unknown", chats: [] });

    lines.length = 0;
    m.ingest(sb(), { activeThreads: 1, liveAgents: 1, cpuLoad: 0.2 }, NOW);
    expect(lines).toEqual(["[vm-health] vm sb-1 (my-app) new -> unknown: no health facts | heartbeatAge=0m size=large canUpsize=true"]);
  });

  test("orphan child tasks are logged once each", () => {
    const { m, lines } = monitor();
    const t = task("turn-item-1", { childThreadId: "kid", child: { status: "completed", activeRun: false, activityRunStatus: null, updatedAgeSecs: 20 * MIN } });
    m.ingest(sb(), heartbeat([chat("p", { tasks: [t] })]), NOW);
    m.ingest(sb(), heartbeat([chat("p", { tasks: [t] })]), NOW + 60_000);
    expect(lines.filter((l) => l.includes("orphanChildTask"))).toEqual([
      "[vm-health] orphanChildTask sb-1/p task=turn-item-1 child=kid childStatus=completed childAge=20m",
    ]);
  });

  test("status lists only redacted commands and the minutes without progress", () => {
    const { m } = monitor();
    m.ingest(sb(), heartbeat([chat("q", { updatedAgeSecs: 200 * MIN, commands: cmds(1, 0) })]), NOW);
    expect(m.status(sb(), NOW + 60_000, false, (id) => (id === "q" ? "Fix flaky test" : null))).toEqual({
      class: "ok",
      reason: null,
      heartbeatAgeSecs: 60,
      shellUnavailable: false,
      io: { someAvg60: 2, someAvg300: 1.5, fullAvg60: 1, fullAvg300: 0.5 },
      memAvailPct: 60,
      load1PerCpu: 0.5,
      cpus: 8,
      size: "large",
      canUpsize: true,
      chats: [
        {
          threadId: "q",
          title: "Fix flaky test",
          class: "quiet-command",
          reason: "no progress 201m; 1 command(s) used 0.0% of a core over 60s",
          minsWithoutProgress: 201,
          topCommand: "bun test --no-orphans --coverage",
        },
      ],
      orphanChildTasks: [],
    });
  });
});

describe("hub.vmHealth config", () => {
  const load = (vmHealth: string) => {
    const file = join(mkdtempSync(join(tmpdir(), "t3-vm-health-")), "sentinel.yaml");
    writeFileSync(
      file,
      `domain: example.com\ncontrolSecret: test-secret-0123456789abcdef\nhub:\n  host: boat.example.com\n${vmHealth}\nslots: []\nprojects: {}\n`,
    );
    return loadConfig(file);
  };

  test("defaults, and each threshold overridable on its own", () => {
    expect(resolveVmHealthThresholds(load(""))).toEqual(T);
    expect(T).toEqual({
      progressStaleMins: 30,
      quietCommandMins: 120,
      ghostMins: 180,
      quietCpuPct: 1,
      saturatedIoSomeAvg300: 80,
      saturatedMemAvailPct: 10,
      silentMins: 5,
      orphanChildMins: 15,
      reminderMins: 60,
      confirmHeartbeats: 2,
    });
    expect(resolveVmHealthThresholds(load("  vmHealth:\n    ghostMins: 240\n    saturatedMemAvailPct: 12"))).toEqual({ ...T, ghostMins: 240, saturatedMemAvailPct: 12 });
  });

  test("rejects unknown keys and non-positive values", () => {
    expect(() => load("  vmHealth:\n    ghostMinutes: 240")).toThrow('Unknown config "hub.vmHealth.ghostMinutes"');
    expect(() => load("  vmHealth:\n    ghostMins: 0")).toThrow('"hub.vmHealth.ghostMins" must be a positive number');
    expect(() => load("  vmHealth: 5")).toThrow('"hub.vmHealth" must be an object');
  });
});
