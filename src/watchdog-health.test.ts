import { describe, expect, test } from "bun:test";
import { readdir, readFile, readlink } from "node:fs/promises";
import { WATCHDOG_SCRIPT, loadWatchdogDeclarations } from "./testing/watchdog-script.ts";

/**
 * The health facts `scripts/watchdog.mjs` adds to its heartbeat: per live chat, the agent process
 * (by cwd), the commands it runs and their CPU over the window, and VM pressure. Fixtures are
 * read-only scans of prod VMs on 2026-11-30.
 */

type Proc = {
  pid: number;
  ppid: number;
  comm: string;
  state: string;
  cpuTicks: number;
  startTicks: number;
  rssKb: number;
  cwd: string | null;
};
type Sample = { atMs: number; byKey: Map<string, number> };
type Top = { pid: number; comm: string; ageSecs: number; cpuSecs: number | null; state: string; rssMb: number };
type Commands =
  | { unknown: string }
  | { agentPid: number | null; agentComm: string | null; count: number; dCount: number; cpuSecs: number | null; top: Top[] };
type Chat = {
  threadId: string;
  subagent: boolean;
  status: string | null;
  activityRunStatus: string | null;
  updatedAgeSecs: number | null;
  itemCount: number | null;
  blockedOnThreadWait: boolean;
  tasks: Array<{ id: string; kind: string | null; awaited: boolean; childThreadId: string | null; child: Record<string, unknown> | null }>;
  commands: Commands;
};

const fns = loadWatchdogDeclarations<{
  parseProcStat: (text: string) => Proc | null;
  parsePressure: (text: string) => Record<string, number> | null;
  redactCommand: (cmd: string) => string;
  buildChatsHealth: (
    liveRows: Array<Record<string, unknown>>,
    threads: Array<Record<string, unknown>>,
    procs: Proc[],
    prev: Sample | null,
    uptimeSecs: number,
    nowMs: number,
  ) => { chats: Chat[]; chatsOmitted: number };
  topProcesses: (procs: Proc[], prev: Sample | null, uptimeSecs: number, n: number) => Top[];
  cpuSampleOf: (procs: Proc[], atMs: number) => Sample;
}>(
  [
    "CLK_TCK",
    "PAGE_KB",
    "COMMAND_AFTER_SECS",
    "HEALTH_MAX_CHATS",
    "HEALTH_MAX_TASKS",
    "HEALTH_TOP",
    "pendingBackgroundWork",
    "parseProcStat",
    "parsePressure",
    "REDACTIONS",
    "redactCommand",
    "procKey",
    "procCpuSecs",
    "topEntry",
    "rankByCpu",
    "isoAgeSecs",
    "buildChatsHealth",
    "topProcesses",
    "cpuSampleOf",
  ],
);

const WT = "/home/user/.t3/worktrees/zumith-v2";
const NOW = Date.parse("2026-11-30T17:45:00Z");
const minsAgo = (m: number) => new Date(NOW - m * 60_000).toISOString();

let nextPid = 1000;
/** A process: start and CPU in seconds (CLK_TCK 100), RSS in MB. */
function proc(ppid: number, comm: string, o: { cwd?: string | null; start: number; cpu?: number; state?: string; rssMb?: number; pid?: number }): Proc {
  return {
    pid: o.pid ?? nextPid++,
    ppid,
    comm,
    state: o.state ?? "S",
    cpuTicks: Math.round((o.cpu ?? 0) * 100),
    startTicks: Math.round(o.start * 100),
    rssKb: Math.round((o.rssMb ?? 10) * 1024),
    cwd: o.cwd === undefined ? null : o.cwd,
  };
}
/** The previous sample: each listed process had `cpu - delta` seconds 60 s ago. */
function prevSample(deltas: Array<[Proc, number]>): Sample {
  const byKey = new Map<string, number>();
  for (const [p, delta] of deltas) byKey.set(`${p.pid}:${p.startTicks}`, p.cpuTicks - Math.round(delta * 100));
  return { atMs: NOW - 60_000, byKey };
}
const row = (id: string, o: Record<string, unknown> = {}) => ({
  id,
  status: "running",
  activityRunStatus: "running",
  updatedAt: minsAgo(0),
  itemCount: 40,
  blockedOnThreadWait: false,
  pendingBackgroundTasks: [],
  ...o,
});
const mapped = (c: Commands) => {
  if ("unknown" in c) throw new Error(`commands unknown: ${c.unknown}`);
  return c;
};

describe("watchdog /proc parsing", () => {
  test("parseProcStat reads state, ppid, utime+stime, starttime and RSS past a comm with spaces and parens", () => {
    // Fields after comm: state ppid pgrp session tty tpgid flags minflt cminflt majflt cmajflt utime stime cutime cstime
    // priority nice threads itrealvalue starttime vsize rss ...
    const stat = "4242 (node (Main) x) D 4100 4242 4242 0 -1 4194560 1 0 0 0 1500 250 0 0 20 0 11 0 987654 123456789 2048 18446744073709551615";
    expect(fns.parseProcStat(stat)).toEqual({
      pid: 4242,
      ppid: 4100,
      comm: "node (Main) x",
      state: "D",
      cpuTicks: 1750,
      startTicks: 987654,
      rssKb: 2048 * 4,
      cwd: null,
    });
    expect(fns.parseProcStat("garbage")).toBeNull();
  });

  test("parsePressure reads some and full avg60 and avg300", () => {
    const io = "some avg10=99.10 avg60=98.90 avg300=98.70 total=123\nfull avg10=85.00 avg60=83.20 avg300=82.00 total=99\n";
    expect(fns.parsePressure(io)).toEqual({ someAvg60: 98.9, someAvg300: 98.7, fullAvg60: 83.2, fullAvg300: 82 });
    expect(fns.parsePressure("")).toBeNull();
  });
});

describe("watchdog command redaction", () => {
  test("worktree paths become <wt>/ and secrets are redacted", () => {
    const r = fns.redactCommand;
    expect(r(`node ${WT}/t3-ab12cd/node_modules/.bin/vitest run src/a.test.ts`)).toBe("node <wt>/node_modules/.bin/vitest run src/a.test.ts");
    expect(r(`git -C ${WT}/t3-ab12cd status`)).toBe("git -C <wt> status");
    expect(r("curl -H Authorization: Bearer sk-live.abc https://api.x.dev")).toBe("curl -H Authorization: Bearer <redacted> https://api.x.dev");
    expect(r("gh auth login --token ghp_short --password=hunter2")).toBe("gh auth login --token <redacted> --password=<redacted>");
    expect(r("tool --api-key abc --auth=xyz --secret s")).toBe("tool --api-key <redacted> --auth=<redacted> --secret <redacted>");
    expect(r("git clone https://bob:pa55@github.com/o/r.git")).toBe("git clone https://<redacted>@github.com/o/r.git");
    expect(r("GITHUB_TOKEN=abc ./run")).toBe("GITHUB_TOKEN=<redacted> ./run");
    expect(r("git checkout 0123456789abcdef0123456789abcdef01234567")).toBe("git checkout <redacted>");
    expect(r("echo eyJhbGciOiJIUzI1NiJ9eyJzdWIiOiIxMjM0NTY3ODkwIn0")).toBe("echo <redacted>");
  });

  test("truncates to about 80 characters after redacting", () => {
    const out = fns.redactCommand(`bun test ${"x/".repeat(30)}.ts --token ${"a".repeat(10)} ${"y ".repeat(40)}`);
    expect(out.length).toBeLessThanOrEqual(81);
    expect(out.endsWith("…")).toBe(true);
    expect(out).toContain("--token <redacted>");
    expect(fns.redactCommand("a   b\tc")).toBe("a b c");
  });
});

describe("watchdog chat health from processes", () => {
  test("healthy busy VM: helpers at +0/+1 s are not commands; later descendants are, with CPU over the window", () => {
    const wt = `${WT}/t3-busy1`;
    const t3 = proc(1, "t3", { start: 100, cwd: "/home/user" });
    const agent = proc(t3.pid, "claude", { cwd: wt, start: 5000, cpu: 300 });
    const sh = proc(agent.pid, "sh", { cwd: wt, start: 5000 });
    const py = proc(agent.pid, "python3", { cwd: wt, start: 5001 });
    const cua = proc(py.pid, "cua-driver", { cwd: wt, start: 5001 });
    const mainThread = proc(agent.pid, "node-MainThread", { cwd: wt, start: 5001, cpu: 20 });
    const bash = proc(agent.pid, "bash", { cwd: wt, start: 5603, cpu: 0.1 });
    const timeout = proc(bash.pid, "timeout", { cwd: wt, start: 5604 });
    const vitest = proc(timeout.pid, "node", { cwd: wt, start: 5605, cpu: 120, state: "D", rssMb: 900 });
    const esbuild = proc(vitest.pid, "esbuild", { cwd: wt, start: 5606, cpu: 30 });
    const workerd = Array.from({ length: 6 }, (_, i) =>
      proc(vitest.pid, "workerd", { cwd: wt, start: 5610, cpu: 40 + i, state: i % 2 === 0 ? "D" : "R", rssMb: 300 }),
    );
    const procs = [t3, agent, sh, py, cua, mainThread, bash, timeout, vitest, esbuild, ...workerd];
    const prev = prevSample([
      [agent, 2],
      [mainThread, 1],
      [bash, 0],
      [timeout, 0],
      [vitest, 30],
      [esbuild, 5],
      ...workerd.map((w, i) => [w, 10 + i] as [Proc, number]),
    ]);

    const { chats } = fns.buildChatsHealth([row("busy", { worktreePath: wt, updatedAt: minsAgo(8) })], [], procs, prev, 6300, NOW);
    expect(chats).toHaveLength(1);
    expect(chats[0]).toMatchObject({ threadId: "busy", subagent: false, status: "running", updatedAgeSecs: 480, itemCount: 40 });
    const c = mapped(chats[0]!.commands);
    expect(c.agentPid).toBe(agent.pid);
    expect(c.agentComm).toBe("claude");
    // bash, timeout, vitest, esbuild and 6 workerd; sh, python3, cua-driver and node-MainThread are helpers
    expect(c.count).toBe(10);
    expect(c.dCount).toBe(4);
    expect(c.cpuSecs).toBe(30 + 5 + (10 + 11 + 12 + 13 + 14 + 15));
    expect(c.top.map((t) => t.comm)).toEqual(["node", "workerd", "workerd"]);
    expect(c.top[0]).toMatchObject({ pid: vitest.pid, cpuSecs: 30, state: "D", rssMb: 900, ageSecs: 695 });
  });

  test("saturated VM: the verify tree under devin's late MainThread counts, D workers lead by CPU delta", () => {
    const wt = `${WT}/t3-sub9`;
    const devin = proc(1, "devin", { cwd: wt, start: 0, cpu: 900 });
    const mainThread = proc(devin.pid, "MainThread", { cwd: wt, start: 71 * 60, cpu: 50 });
    const sh = proc(mainThread.pid, "sh", { cwd: wt, start: 4300 });
    const pnpm = proc(sh.pid, "node", { cwd: wt, start: 4320, cpu: 12 });
    const runCov = proc(pnpm.pid, "bun", { cwd: wt, start: 4330, cpu: 5, state: "D" });
    const bunTest = proc(runCov.pid, "bun", { cwd: wt, start: 4335, cpu: 40, state: "D", rssMb: 600 });
    const rss = [3.3, 7.1, 7.6, 6.4];
    const cpu = [158, 433, 390, 210];
    const workers = rss.map((gb, i) => proc(bunTest.pid, "bun", { cwd: wt, start: 4340, cpu: cpu[i], state: "D", rssMb: gb * 1024 }));
    const uptime = 4320 + 130 * 60;
    const procs = [devin, mainThread, sh, pnpm, runCov, bunTest, ...workers];
    const prev = prevSample([[devin, 0], [mainThread, 0], [sh, 0], [pnpm, 0], [runCov, 0], [bunTest, 1], ...workers.map((w, i) => [w, [3, 9, 7, 4][i]!] as [Proc, number])]);

    const rows = [
      row("sub9", { lineage: { relationshipToParent: "subagent" }, worktreePath: wt, updatedAt: minsAgo(119) }),
      row("parent", { worktreePath: `${WT}/t3-parent`, updatedAt: minsAgo(118), pendingBackgroundTasks: [{ taskId: "turn-item-77", kind: "subagent", childThreadId: "sub9" }] }),
    ];
    const { chats } = fns.buildChatsHealth(rows, rows, procs, prev, uptime, NOW);
    const sub = chats.find((c) => c.threadId === "sub9")!;
    expect(sub).toMatchObject({ subagent: true, updatedAgeSecs: 119 * 60 });
    const c = mapped(sub.commands);
    expect(c.agentComm).toBe("devin");
    expect(c.count).toBe(9);
    expect(c.dCount).toBe(6);
    expect(c.cpuSecs).toBe(1 + 3 + 9 + 7 + 4);
    expect(c.top.map((t) => t.cpuSecs)).toEqual([9, 7, 4]);
    expect(c.top[0]).toMatchObject({ comm: "bun", state: "D", rssMb: Math.round(7.1 * 1024) });

    // The parent's process is gone from this scan: no command behind it, and its child task carries the child's facts
    const parent = chats.find((c) => c.threadId === "parent")!;
    expect(parent.commands).toEqual({ agentPid: null, agentComm: null, count: 0, dCount: 0, cpuSecs: 0, top: [] });
    expect(parent.tasks).toEqual([
      {
        id: "turn-item-77",
        kind: "subagent",
        awaited: false,
        childThreadId: "sub9",
        child: { status: "running", activeRun: false, activityRunStatus: "running", updatedAgeSecs: 119 * 60 },
      },
    ]);
  });

  test("long run with no commands: only the agent's helpers, so zero commands", () => {
    const wt = `${WT}/t3-long`;
    const agent = proc(1, "claude", { cwd: wt, start: 100, cpu: 103 });
    const procs = [agent, proc(agent.pid, "sh", { cwd: wt, start: 100 }), proc(agent.pid, "python3", { cwd: wt, start: 101 })];
    const { chats } = fns.buildChatsHealth([row("long", { worktreePath: wt })], [], procs, prevSample([[agent, 1]]), 100 + 154 * 60, NOW);
    expect(chats[0]!.updatedAgeSecs).toBe(0);
    expect(mapped(chats[0]!.commands)).toMatchObject({ agentComm: "claude", count: 0, dCount: 0, cpuSecs: 0, top: [] });
  });

  test("project root: maps when exactly one live row has it, even when the T3 server shares that cwd", () => {
    const root = "/home/user/zumith-v2";
    const wt = `${WT}/t3-other`;
    const t3 = proc(1, "t3", { cwd: root, start: 10 });
    const rootAgent = proc(t3.pid, "claude", { cwd: root, start: 200 });
    const rootCmd = proc(rootAgent.pid, "bash", { cwd: root, start: 400, cpu: 2 });
    const otherAgent = proc(t3.pid, "claude", { cwd: wt, start: 300 });
    const procs = [t3, rootAgent, rootCmd, otherAgent];
    const { chats } = fns.buildChatsHealth(
      [row("root", { worktreePath: root }), row("other", { worktreePath: wt })],
      [],
      procs,
      prevSample([[rootCmd, 1]]),
      1000,
      NOW,
    );
    expect(mapped(chats.find((c) => c.threadId === "root")!.commands)).toMatchObject({ agentPid: rootAgent.pid, count: 1, cpuSecs: 1 });
    expect(mapped(chats.find((c) => c.threadId === "other")!.commands)).toMatchObject({ agentPid: otherAgent.pid, count: 0 });
  });

  test("missing facts mark the commands unknown, never zero", () => {
    const wt = `${WT}/t3-shared`;
    const agent = proc(1, "claude", { cwd: wt, start: 10 });
    const procs = [agent, proc(agent.pid, "bash", { cwd: wt, start: 500 })];
    const shared = fns.buildChatsHealth([row("a", { worktreePath: wt }), row("b", { worktreePath: wt })], [], procs, null, 1000, NOW).chats;
    expect(shared.map((c) => c.commands)).toEqual([{ unknown: "shared-worktree" }, { unknown: "shared-worktree" }]);

    expect(fns.buildChatsHealth([row("a")], [], procs, null, 1000, NOW).chats[0]!.commands).toEqual({ unknown: "no-worktree" });

    // Two unrelated topmost processes in one worktree: which is the agent is unknown
    const twoAgents = [agent, proc(1, "claude", { cwd: wt, start: 20 })];
    expect(fns.buildChatsHealth([row("a", { worktreePath: wt })], [], twoAgents, null, 1000, NOW).chats[0]!.commands).toEqual({
      unknown: "several-agents",
    });

    // First heartbeat after start (no previous sample): CPU over the window is unknown, not 0
    const first = mapped(fns.buildChatsHealth([row("a", { worktreePath: wt })], [], procs, null, 1000, NOW).chats[0]!.commands);
    expect(first).toMatchObject({ count: 1, cpuSecs: null });
    expect(first.top[0]!.cpuSecs).toBeNull();
  });

  test("background tasks: id prefix, awaited, and the child's facts when it is in the local shell", () => {
    const threads = [
      row("p", {
        pendingBackgroundTasks: [
          { taskId: "pull-request-watch:OmarAlex24/t3-boat-sentinel#70", kind: "watch", awaited: true },
          { taskId: "call_9f76abc", kind: "subagent", childThreadId: "elsewhere" },
          { taskId: "exec:0#32f2", kind: "command" },
        ],
      }),
    ];
    const tasks = fns.buildChatsHealth(threads, threads, [], null, 1000, NOW).chats[0]!.tasks;
    expect(tasks).toEqual([
      { id: "pull-request-watch:OmarA", kind: "watch", awaited: true, childThreadId: null, child: null },
      { id: "call_9f76abc", kind: "subagent", awaited: false, childThreadId: "elsewhere", child: null },
      { id: "exec:0#32f2", kind: "command", awaited: false, childThreadId: null, child: null },
    ]);

    const done = row("kid", { status: "completed", activityRunStatus: null, updatedAt: minsAgo(20) });
    const parent = row("p", { pendingBackgroundTasks: [{ taskId: "turn-item-1", childThreadId: "kid" }] });
    expect(fns.buildChatsHealth([parent], [parent, done], [], null, 1000, NOW).chats[0]!.tasks[0]!.child).toEqual({
      status: "completed",
      activeRun: false,
      activityRunStatus: null,
      updatedAgeSecs: 1200,
    });
  });

  test("bounds the payload", () => {
    const rows = Array.from({ length: 25 }, (_, i) =>
      row(`t${i}`, { pendingBackgroundTasks: Array.from({ length: 14 }, (_, j) => ({ taskId: `bash:${j}` })) }),
    );
    const { chats, chatsOmitted } = fns.buildChatsHealth(rows, rows, [], null, 1000, NOW);
    expect(chats).toHaveLength(20);
    expect(chatsOmitted).toBe(5);
    expect(chats[0]!.tasks).toHaveLength(10);
  });

  test("VM-wide top processes by CPU delta, and the sample keyed by pid and start time", () => {
    const a = proc(1, "bun", { start: 10, cpu: 100, state: "D" });
    const b = proc(1, "node", { start: 10, cpu: 500 });
    const c = proc(1, "tsc", { start: 10, cpu: 50 });
    const d = proc(1, "sh", { start: 10, cpu: 1 });
    const prev = prevSample([[a, 40], [b, 1], [c, 20], [d, 0]]);
    expect(fns.topProcesses([a, b, c, d], prev, 1000, 3).map((t) => [t.comm, t.cpuSecs])).toEqual([["bun", 40], ["tsc", 20], ["node", 1]]);
    // No previous sample: rank by total CPU, deltas unknown
    expect(fns.topProcesses([a, b, c, d], null, 1000, 2).map((t) => [t.comm, t.cpuSecs])).toEqual([["node", null], ["bun", null]]);

    const sample = fns.cpuSampleOf([a, b], NOW);
    expect(sample.atMs).toBe(NOW);
    expect(sample.byKey.get(`${a.pid}:${a.startTicks}`)).toBe(a.cpuTicks);
    // A reused pid (new start time) is a new process: its whole CPU is in the window
    const reused = { ...a, startTicks: a.startTicks + 1, cpuTicks: 300 };
    expect(fns.topProcesses([reused], sample, 1000, 1)[0]!.cpuSecs).toBe(3);
  });
});

describe("watchdog heartbeat with health", () => {
  type Sent = Array<Record<string, unknown>>;
  const load = (collectHealth: (shell: unknown, now: number) => Promise<unknown>) => {
    const sent: Sent = [];
    const fn = loadWatchdogDeclarations<{
      maybeSendHeartbeat: (now: number, shell: Record<string, unknown> | null) => unknown;
      settled: () => Promise<void>;
    }>(["withTimeout", "maybeSendHeartbeat"], {
      HEARTBEAT_EVERY_MS: 60_000,
      HEALTH_TIMEOUT_MS: 30,
      lastHeartbeatAt: 0,
      healthCollection: null,
      lastSend: null,
      cpuLoad: 0.42,
      collectHealth,
      logThrottled: () => {},
      notifySentinel: async (event: string, detail: Record<string, unknown>) => {
        sent.push({ event, ...detail });
        return true;
      },
    });
    return { ...fn, sent };
  };
  const shell = { activeTopLevelCount: 1, liveAgentCount: 2 };
  const flush = (ms = 0) => new Promise((r) => setTimeout(r, ms));

  test("sends health with the counts, fire-and-forget, at most once per HEARTBEAT_EVERY_MS", async () => {
    const hb = load(async () => ({ v: 1, vm: { cpus: 8 } }));
    expect(hb.maybeSendHeartbeat(100_000, shell)).toBeUndefined();
    expect(hb.sent).toHaveLength(0);
    await flush();
    expect(hb.sent).toEqual([{ event: "heartbeat", activeThreads: 1, liveAgents: 2, cpuLoad: 0.42, health: { v: 1, vm: { cpus: 8 } } }]);
    hb.maybeSendHeartbeat(159_999, shell);
    await flush();
    expect(hb.sent).toHaveLength(1);
  });

  test("the shell-failure path still sends a heartbeat, marked shellUnavailable", async () => {
    const hb = load(async (s) => ({ v: 1, top: s === null ? [{ comm: "bun" }] : [] }));
    hb.maybeSendHeartbeat(100_000, null);
    await flush();
    expect(hb.sent).toEqual([{ event: "heartbeat", shellUnavailable: true, cpuLoad: 0.42, health: { v: 1, top: [{ comm: "bun" }] } }]);
  });

  test("a failing or hung collection never stops the heartbeat, and a hung one is not started again", async () => {
    const failing = load(async () => {
      throw new Error("EACCES");
    });
    failing.maybeSendHeartbeat(100_000, shell);
    await flush();
    expect(failing.sent).toEqual([{ event: "heartbeat", activeThreads: 1, liveAgents: 2, cpuLoad: 0.42 }]);

    let calls = 0;
    const hung = load(() => {
      calls++;
      return new Promise(() => {});
    });
    hung.maybeSendHeartbeat(100_000, shell);
    await flush(60);
    expect(hung.sent).toHaveLength(1);
    expect(hung.sent[0]!.health).toBeUndefined();
    hung.maybeSendHeartbeat(160_000, shell);
    await flush(5);
    expect(hung.sent).toHaveLength(2);
    expect(calls).toBe(1);
  });

  test("tick sends the heartbeat on both paths without awaiting it, before the shell-failure return", () => {
    const tickStart = WATCHDOG_SCRIPT.indexOf("async function tick()");
    const shellFailure = WATCHDOG_SCRIPT.indexOf("shellFailingSince ??= now;", tickStart);
    const failureReturn = WATCHDOG_SCRIPT.indexOf("return;", shellFailure);
    const failureBeat = WATCHDOG_SCRIPT.indexOf("maybeSendHeartbeat(now, null);", shellFailure);
    expect(failureBeat).toBeGreaterThan(shellFailure);
    expect(failureBeat).toBeLessThan(failureReturn);
    expect(WATCHDOG_SCRIPT.indexOf("maybeSendHeartbeat(now, shell);", failureReturn)).toBeGreaterThan(failureReturn);
    expect(WATCHDOG_SCRIPT).not.toContain("await maybeSendHeartbeat");
    // A sleep gap invalidates the CPU window
    const gap = WATCHDOG_SCRIPT.indexOf("resumed after sleep gap");
    expect(WATCHDOG_SCRIPT.indexOf("procSample = null;", gap)).toBeLessThan(WATCHDOG_SCRIPT.indexOf("lastTickAt = now;", gap));
  });
});

describe.skipIf(process.platform !== "linux")("watchdog reads the real /proc (Linux)", () => {
  test("finds this test process with its cwd, and VM facts", async () => {
    const fns = loadWatchdogDeclarations<{
      readProcs: () => Promise<{ uptimeSecs: number; procs: Proc[] }>;
      readCommandLine: (pid: number, comm: string) => Promise<string>;
      readVmFacts: () => Promise<Record<string, unknown>>;
    }>(["CLK_TCK", "PAGE_KB", "parseProcStat", "parsePressure", "REDACTIONS", "redactCommand", "readProcs", "readCommandLine", "readMemInfo", "readLoadAvg", "readVmFacts"], {
      readFile,
      readdir,
      readlink,
      readFileSync: (await import("node:fs")).readFileSync,
      CPU_COUNT: 2,
    });
    const { uptimeSecs, procs } = await fns.readProcs();
    expect(uptimeSecs).toBeGreaterThan(0);
    const me = procs.find((p) => p.pid === process.pid)!;
    expect(me.cwd).toBe(process.cwd());
    expect(me.cpuTicks).toBeGreaterThan(0);
    expect((await fns.readCommandLine(process.pid, me.comm)).length).toBeGreaterThan(0);
    const vm = await fns.readVmFacts();
    expect(vm.cpus).toBe(2);
    expect(typeof vm.memAvailPct).toBe("number");
  });
});
