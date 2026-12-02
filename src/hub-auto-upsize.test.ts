import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { BoatExecResult, BoatSandbox, ResumeResult } from "./boat.ts";
import { loadConfig, resolveAutoUpsizeConfig, type SentinelConfig } from "./config.ts";
import { createSentinelServer, type SentinelServerHandle } from "./index.ts";
import { StateStore, type HubSandboxRecord } from "./state.ts";
import { evaluateWatchdogOverload } from "./watchdog-overload.ts";

const cleanups: Array<() => void | Promise<void>> = [];
afterEach(async () => {
  while (cleanups.length) await cleanups.pop()!();
});

function tempDir(prefix = "t3-auto-upsize-"): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

function makeConfig(stateDir: string, patch?: (cfg: SentinelConfig) => void): SentinelConfig {
  const cfg: SentinelConfig = {
    domain: "boat.example.com",
    controlHost: "sentinel.boat.example.com",
    controlSecret: "test-secret-0123456789abcdef",
    listenHost: "127.0.0.1",
    listenPort: 0,
    stateDir,
    hub: { host: "boat.boat.example.com", label: "Boat", maxSandboxes: 4 },
    boat: {
      baseSnapshot: "base-t3",
      defaultSize: "large",
      sleepAfterSecs: 1800,
      archiveGraceSecs: 60,
      deleteWhen: "archived-or-settled",
      archiveAction: "delete",
      settleAction: "park",
      reaperIntervalSecs: 600,
      maxSleepingHours: 0,
      sandboxPrefix: "t3-",
      hostVisibility: "public",
      injectFiles: [],
      autoUpsize: { to: "xlarge", sustainSecs: 5 },
    },
    t3: { version: "0.1.14", channel: "stable", autoUpdateOnWake: false },
    projects: {
      "my-app": {
        repo: "https://github.com/example/my-app.git",
        snapshot: "env-my-app",
        workdir: "/home/user/my-app",
      },
    },
    wakePolicy: "manual",
    slots: [],
  };
  patch?.(cfg);
  return cfg;
}

function yamlConfig(extraBoat = "", extraProject = ""): string {
  return `
domain: example.com
controlSecret: test-secret-0123456789abcdef
listenPort: 0
stateDir: ./data
hub:
  host: boat.example.com
  label: Boat
  maxSandboxes: 2
t3:
  version: latest
  channel: stable
  autoUpdateOnWake: false
boat:
  defaultSize: large
  baseSnapshot: base-t3
  sleepAfterSecs: 600
  archiveGraceSecs: 20
  deleteWhen: archived-or-settled
  archiveAction: delete
  settleAction: park
  reaperIntervalSecs: 300
  maxSleepingHours: 0
  sandboxPrefix: t3s-
  injectFiles: []
${extraBoat}
wakePolicy: manual
slots: []
projects:
  my-app:
    snapshot: env-my-app
    workdir: /home/user/my-app
${extraProject}
`;
}

function loadYaml(extraBoat = "", extraProject = ""): SentinelConfig {
  const dir = tempDir("t3-auto-upsize-config-");
  const file = join(dir, "sentinel.yaml");
  writeFileSync(file, yamlConfig(extraBoat, extraProject));
  return loadConfig(file);
}

describe("autoUpsize config", () => {
  test("resolveAutoUpsizeConfig applies defaults, global values, per-repo overrides, and per-repo false", () => {
    const dir = tempDir();
    const cfg = makeConfig(dir, (c) => {
      c.boat.autoUpsize = {
        to: "xlarge",
        minAvailableMemPct: 12,
        minLoadPerCpu: 1.5,
        sustainSecs: 30,
        onOomKill: false,
        autoContinue: false,
      };
    });
    expect(resolveAutoUpsizeConfig(cfg)).toEqual({
      to: "xlarge",
      minAvailableMemPct: 12,
      minLoadPerCpu: 1.5,
      highLoadPerCpu: 3,
      sustainSecs: 30,
      onOomKill: false,
      autoContinue: false,
    });

    const project = { ...cfg.projects["my-app"], autoUpsize: { to: "xxlarge", sustainSecs: 45 } };
    expect(resolveAutoUpsizeConfig(cfg, project)).toEqual({
      to: "xxlarge",
      minAvailableMemPct: 15,
      minLoadPerCpu: 2,
      highLoadPerCpu: 3,
      sustainSecs: 45,
      onOomKill: true,
      autoContinue: true,
    });
    expect(
      resolveAutoUpsizeConfig(cfg, { ...cfg.projects["my-app"], autoUpsize: { to: "xxlarge", minLoadPerCpu: 4 } }),
    ).toMatchObject({ minLoadPerCpu: 4, highLoadPerCpu: 4 });
    expect(
      resolveAutoUpsizeConfig(cfg, { ...cfg.projects["my-app"], autoUpsize: { to: "xxlarge", highLoadPerCpu: 0 } }),
    ).toMatchObject({ minLoadPerCpu: 2, highLoadPerCpu: 0 });
    expect(resolveAutoUpsizeConfig(cfg, { ...cfg.projects["my-app"], autoUpsize: false })).toBeNull();

    cfg.boat.autoUpsize = undefined;
    expect(resolveAutoUpsizeConfig(cfg, project)).toEqual({
      to: "xxlarge",
      minAvailableMemPct: 15,
      minLoadPerCpu: 2,
      highLoadPerCpu: 3,
      sustainSecs: 45,
      onOomKill: true,
      autoContinue: true,
    });
  });

  test("loadConfig accepts global and per-project autoUpsize and rejects invalid values", () => {
    const good = loadYaml(
      `  autoUpsize:\n    to: xlarge\n    minAvailableMemPct: 20\n    minLoadPerCpu: 1.25\n    highLoadPerCpu: 2.5\n    sustainSecs: 10\n    onOomKill: false\n    autoContinue: false`,
      `    autoUpsize:\n      to: xxlarge\n      highLoadPerCpu: 0\n      sustainSecs: 15`,
    );
    expect(good.boat.autoUpsize).toMatchObject({ to: "xlarge", minAvailableMemPct: 20, highLoadPerCpu: 2.5, sustainSecs: 10 });
    expect(good.projects["my-app"].autoUpsize).toMatchObject({ to: "xxlarge", highLoadPerCpu: 0, sustainSecs: 15 });
    expect(resolveAutoUpsizeConfig(good, good.projects["my-app"])).toMatchObject({ to: "xxlarge", highLoadPerCpu: 0, sustainSecs: 15 });

    const invalidGlobalValues = [
      `  autoUpsize:\n    to: ""`,
      `  autoUpsize:\n    to: xlarge\n    minAvailableMemPct: 0`,
      `  autoUpsize:\n    to: xlarge\n    minAvailableMemPct: 100`,
      `  autoUpsize:\n    to: xlarge\n    minLoadPerCpu: 0`,
      `  autoUpsize:\n    to: xlarge\n    highLoadPerCpu: -1`,
      `  autoUpsize:\n    to: xlarge\n    sustainSecs: 4`,
    ];
    for (const extra of invalidGlobalValues) {
      expect(() => loadYaml(extra)).toThrow(/autoUpsize/);
    }
    expect(() => loadYaml("", `    autoUpsize:\n      sustainSecs: 10`)).toThrow(/projects\.my-app\.autoUpsize\.to/);
    expect(() => loadYaml("", `    autoUpsize: true`)).toThrow(/projects\.my-app\.autoUpsize/);
  });
});

describe("watchdog overload evaluator", () => {
  const cfg = { minAvailableMemPct: 15, minLoadPerCpu: 2, sustainSecs: 10, onOomKill: true };
  const input = (patch: Record<string, unknown> = {}) => ({
    now: 100_000,
    cpus: 4,
    memTotalKb: 16 * 1024 * 1024,
    memAvailableKb: 1024 * 1024,
    load1: 8,
    oomKill: 7,
    baselineOomKill: 7,
    shellFailingSince: null,
    overloadedSince: null,
    ...patch,
  });

  test("OOM kill delta triggers immediately, while the startup baseline does not", () => {
    const baseline = evaluateWatchdogOverload(cfg, input({ baselineOomKill: null }));
    expect(baseline.baselineOomKill).toBe(7);
    expect(baseline.trigger).toBeNull();

    const triggered = evaluateWatchdogOverload(cfg, input({ oomKill: 9, baselineOomKill: 7 }));
    expect(triggered.trigger?.reason).toBe("oom-kill");
    expect(triggered.trigger?.detail).toMatchObject({ reason: "oom-kill", oomKillsDelta: 2, memAvailPct: 6.25, cpus: 4, load1: 8 });
    expect(evaluateWatchdogOverload({ ...cfg, onOomKill: false }, input({ oomKill: 9 })).trigger).toBeNull();
  });

  test("sustained memory pressure with high load triggers only after sustainSecs", () => {
    const first = evaluateWatchdogOverload(cfg, input({ overloadedSince: null }));
    expect(first.pressure).toBe(true);
    expect(first.overloadedSince).toBe(100_000);
    expect(first.trigger).toBeNull();

    const early = evaluateWatchdogOverload(cfg, input({ now: 109_999, overloadedSince: first.overloadedSince }));
    expect(early.trigger).toBeNull();
    const due = evaluateWatchdogOverload(cfg, input({ now: 110_000, overloadedSince: first.overloadedSince }));
    expect(due.trigger?.reason).toBe("sustained-pressure");
    expect(due.trigger?.detail).toMatchObject({ sustainedSecs: 10, memAvailMb: 1024, load1: 8, cpus: 4 });
  });

  test("low memory plus an unresponsive shell qualifies even without high load; recovery resets the timer", () => {
    const failing = evaluateWatchdogOverload(cfg, input({ load1: 0.2, shellFailingSince: 90_000, overloadedSince: 95_000, now: 105_000 }));
    expect(failing.trigger?.reason).toBe("shell-unresponsive-low-mem");

    const quiet = evaluateWatchdogOverload(cfg, input({ memAvailableKb: 12 * 1024 * 1024, overloadedSince: 90_000 }));
    expect(quiet.pressure).toBe(false);
    expect(quiet.overloadedSince).toBeNull();
    expect(evaluateWatchdogOverload(cfg, input({ memTotalKb: null, memAvailableKb: null })).pressure).toBe(false);
  });

  test("sustained high CPU/IO load triggers even with plenty of free RAM unless highLoadPerCpu is 0", () => {
    const highLoadInput = (patch: Record<string, unknown> = {}) =>
      input({
        cpus: 8,
        memTotalKb: 16 * 1024 * 1024,
        memAvailableKb: 12 * 1024 * 1024,
        load1: 24,
        ...patch,
      });

    const first = evaluateWatchdogOverload(cfg, highLoadInput({ overloadedSince: null }));
    expect(first.pressure).toBe(true);
    expect(first.overloadedSince).toBe(100_000);
    expect(first.trigger).toBeNull();

    const early = evaluateWatchdogOverload(cfg, highLoadInput({ now: 109_999, overloadedSince: first.overloadedSince }));
    expect(early.trigger).toBeNull();

    const due = evaluateWatchdogOverload(cfg, highLoadInput({ now: 110_000, overloadedSince: first.overloadedSince }));
    expect(due.trigger?.reason).toBe("sustained-high-load");
    expect(due.trigger?.detail).toMatchObject({
      reason: "sustained-high-load",
      sustainedSecs: 10,
      memAvailPct: 75,
      load1: 24,
      cpus: 8,
    });

    // An unresponsive shell under high load with plentiful RAM still reports sustained-high-load (not low-mem).
    const withFailingShell = evaluateWatchdogOverload(
      cfg,
      highLoadInput({ now: 110_000, overloadedSince: first.overloadedSince, shellFailingSince: 95_000 }),
    );
    expect(withFailingShell.trigger?.reason).toBe("sustained-high-load");

    // Load dipping below highLoadPerCpu resets the timer when memory is healthy.
    const cooled = evaluateWatchdogOverload(cfg, highLoadInput({ load1: 16, overloadedSince: first.overloadedSince }));
    expect(cooled.pressure).toBe(false);
    expect(cooled.overloadedSince).toBeNull();

    // Setting highLoadPerCpu: 0 disables standalone load-only triggering.
    const disabled = evaluateWatchdogOverload({ ...cfg, highLoadPerCpu: 0 }, highLoadInput({ load1: 40 }));
    expect(disabled.pressure).toBe(false);
    expect(disabled.trigger).toBeNull();
  });

  test("scripts/watchdog.mjs stays self-contained and checks overload before the shell-failure return", () => {
    const script = readFileSync(join(import.meta.dir, "..", "scripts", "watchdog.mjs"), "utf8");
    const imports = [...script.matchAll(/^import .* from "([^"]+)";$/gm)].map((m) => m[1]);
    expect(imports.length).toBeGreaterThan(0);
    expect(imports.every((spec) => spec.startsWith("node:"))).toBe(true);
    expect(script).toContain("/proc/meminfo");
    expect(script).toContain("/proc/loadavg");
    expect(script).toContain("/proc/vmstat");
    expect(script).toContain("baselineOomKill");
    expect(script).toContain("DEFAULT_HIGH_LOAD_PER_CPU");
    expect(script).toContain("sustained-high-load");
    const tickStart = script.indexOf("lastTickAt = now;");
    const firstOverloadCheck = script.indexOf("await checkOverload(now);", tickStart);
    expect(firstOverloadCheck).toBeGreaterThan(tickStart);
    expect(firstOverloadCheck).toBeLessThan(script.indexOf("readDbActivity();", tickStart));
    const shellFailure = script.indexOf("shellFailingSince ??= now;");
    const overloadCheck = script.indexOf("await checkOverload(now);", shellFailure);
    const earlyReturn = script.indexOf("return;", shellFailure);
    expect(shellFailure).toBeGreaterThan(-1);
    expect(overloadCheck).toBeGreaterThan(shellFailure);
    expect(overloadCheck).toBeLessThan(earlyReturn);
  });
});

class MiniBoatClient {
  sandboxes = new Map<string, BoatSandbox>();
  stopped: string[] = [];
  resumed: Array<{ id: string; size: string }> = [];
  execScripts: string[] = [];
  resumeGate: Promise<void> | null = null;
  /** Like Boat: when set, `stop` leaves the VM `stopping` until `info` has been polled this many times. */
  stopPolls = 0;
  /** The transient state `stop` leaves: `stopping` like the CLI, or `archiving` like the REST API. */
  stoppingState: "stopping" | "archiving" = "stopping";
  private stoppingPollsLeft = new Map<string, number>();
  infoCalls = 0;
  /** Resumes refused with `sandbox_stopping`. */
  resumeRefusals = 0;

  constructor(id: string) {
    this.sandboxes.set(id, { id, name: `test-${id}`, state: "running", stoppedAt: null });
  }
  async create(name: string, _size: string, _fromSnapshot?: string): Promise<string> {
    const id = `sb-${this.sandboxes.size + 1}`;
    this.sandboxes.set(id, { id, name, state: "running", stoppedAt: null });
    return id;
  }
  async info(id: string): Promise<BoatSandbox> {
    const sb = this.sandboxes.get(id);
    if (!sb) throw new Error(`sandbox ${id} not found`);
    this.infoCalls++;
    const left = this.stoppingPollsLeft.get(id);
    if ((sb.state === "stopping" || sb.state === "archiving") && left !== undefined) {
      if (left <= 1) {
        this.stoppingPollsLeft.delete(id);
        sb.state = "stopped";
      } else {
        this.stoppingPollsLeft.set(id, left - 1);
      }
    }
    return { ...sb };
  }
  async list(): Promise<BoatSandbox[]> {
    return [...this.sandboxes.values()];
  }
  async resume(id: string, size: string): Promise<ResumeResult> {
    if (this.resumeGate) await this.resumeGate;
    const sb = this.sandboxes.get(id);
    if (!sb) return "data_expired";
    if (sb.state === "stopping" || sb.state === "archiving") {
      this.resumeRefusals++;
      throw new Error(`boat resume failed: {"error":{"code":"sandbox_stopping","message":"sandbox is stopping"}}`);
    }
    this.resumed.push({ id, size });
    sb.state = "running";
    sb.stoppedAt = null;
    return "resumed";
  }
  async stop(id: string): Promise<void> {
    this.stopped.push(id);
    const sb = this.sandboxes.get(id);
    if (sb) {
      sb.state = this.stopPolls > 0 ? this.stoppingState : "stopped";
      if (this.stopPolls > 0) this.stoppingPollsLeft.set(id, this.stopPolls);
      sb.stoppedAt = new Date().toISOString();
    }
  }
  async delete(id: string): Promise<void> {
    this.sandboxes.delete(id);
  }
  async saveSnapshot(): Promise<void> {}
  async namedSnapshots(): Promise<string[]> {
    return ["base-t3", "env-my-app"];
  }
  async hostPublic(id: string): Promise<string> {
    return this.urls.get(id) ?? `http://127.0.0.1:1`;
  }
  urls = new Map<string, string>();
  async exec(_id: string, script: string): Promise<BoatExecResult> {
    this.execScripts.push(script);
    return { exitCode: 0, stdout: "{}", stderr: "" };
  }
  async execOk(id: string, script: string): Promise<string> {
    const res = await this.exec(id, script);
    if (res.exitCode !== 0) throw new Error(res.stderr);
    return res.stdout;
  }
  uploads: Array<{ remotePath: string; content: string | null }> = [];
  async upload(_id: string, localPath: string, remotePath: string): Promise<void> {
    let content: string | null = null;
    try {
      content = readFileSync(localPath, "utf8");
    } catch {}
    this.uploads.push({ remotePath, content });
  }
}

function startFakeVm() {
  const dispatches: Array<Record<string, unknown>> = [];
  /** While set, a `message.dispatch` is answered only once it resolves (the VM is slow to take it). */
  const ctl: { dispatchGate: Promise<void> | null } = { dispatchGate: null };
  /** Every `orchestration.dispatchCommand` type the VM got, in order. */
  const commandTypes: string[] = [];
  const failDispatches = new Set<string>();
  const threads: Array<Record<string, unknown>> = [];
  const server = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    fetch(req, srv) {
      if (req.headers.get("upgrade")?.toLowerCase() === "websocket") {
        return srv.upgrade(req) ? undefined : new Response("upgrade failed", { status: 500 });
      }
      return Response.json({ ok: true });
    },
    websocket: {
      async message(ws, raw) {
        const frame = JSON.parse(String(raw)) as { _tag?: string; id?: string | number; tag?: string; payload?: Record<string, unknown> };
        if (frame._tag === "Ping") {
          ws.send(JSON.stringify({ _tag: "Pong" }));
          return;
        }
        if (frame._tag !== "Request" || !frame.tag) return;
        const id = frame.id!;
        if (frame.tag === "orchestration.dispatchCommand") commandTypes.push(String(frame.payload?.type));
        if (frame.tag === "orchestration.subscribeShell") {
          ws.send(JSON.stringify({
            _tag: "Chunk",
            requestId: id,
            values: [{ kind: "snapshot", snapshot: { schemaVersion: 2, snapshotSequence: 1, projects: [], threads, archivedThreads: [] } }],
          }));
          return;
        }
        if (frame.tag === "subscribeServerConfig") {
          ws.send(JSON.stringify({
            _tag: "Chunk",
            requestId: id,
            values: [{ type: "snapshot", config: { providers: [], settings: {} } }],
          }));
          return;
        }
        if (frame.tag === "subscribeServerLifecycle") {
          ws.send(JSON.stringify({ _tag: "Chunk", requestId: id, values: [{ version: 1, sequence: 1, type: "ready", payload: {} }] }));
          return;
        }
        if (frame.tag === "orchestration.dispatchCommand" && frame.payload?.type === "message.dispatch") {
          dispatches.push(frame.payload);
          if (ctl.dispatchGate) await ctl.dispatchGate;
          if (failDispatches.has(String(frame.payload.threadId))) {
            ws.send(JSON.stringify({
              _tag: "Exit",
              requestId: id,
              exit: { _tag: "Failure", cause: [{ _tag: "Fail", error: { _tag: "DispatchRejectedError", message: "injected dispatch failure" } }] },
            }));
          } else {
            ws.send(JSON.stringify({ _tag: "Exit", requestId: id, exit: { _tag: "Success", value: { sequence: 2, runId: "run-continuation", status: "running" } } }));
          }
          return;
        }
        ws.send(JSON.stringify({ _tag: "Exit", requestId: id, exit: { _tag: "Success", value: { ok: true } } }));
      },
    },
  });
  cleanups.push(() => server.stop(true));
  return { server, url: `http://127.0.0.1:${server.port}`, dispatches, failDispatches, ctl, threads, commandTypes };
}

function threadRow(threadId: string, projectId: string, live: boolean, extra: Record<string, unknown> = {}): Record<string, unknown> {
  return {
    id: threadId,
    projectId,
    title: threadId,
    lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
    status: live ? "running" : "idle",
    activeRunId: live ? `run-${threadId}` : null,
    activityRunStatus: null,
    pendingRuntimeRequest: null,
    pendingBackgroundTasks: [],
    archivedAt: null,
    deletedAt: null,
    settledAt: null,
    ...extra,
  };
}

function seedHubSandbox(handle: SentinelServerHandle, cfg: SentinelConfig, vmUrl: string, sandboxId = "sb-1"): HubSandboxRecord {
  const hub = handle.state.ensureHub(cfg.hub?.label ?? "Boat", Object.keys(cfg.projects));
  const now = new Date().toISOString();
  const record: HubSandboxRecord = {
    sandboxId,
    project: "my-app",
    hubProjectId: hub.projectIds["my-app"],
    vmProjectId: "vm-proj-my-app",
    snapshot: "env-my-app",
    size: "large",
    upstreamUrl: vmUrl,
    upstreamHeaders: null,
    upstreamToken: "upstream-token",
    watchdogSecret: "watchdog-secret",
    llmToken: null,
    klavAgentName: null,
    threadIds: [],
    worktreePaths: [],
    phase: "running",
    createdAt: now,
    lastActiveAt: now,
    lastHeartbeatAt: now,
    sleepingSince: null,
  };
  handle.state.setHubSandbox(record);
  return record;
}

function seedThread(handle: SentinelServerHandle, sandboxId: string, row: Record<string, unknown>): void {
  const hub = handle.hub as unknown as {
    threadToSandbox: Map<string, string>;
    threadShells: Map<string, Record<string, unknown>>;
  };
  const threadId = String(row.id);
  hub.threadToSandbox.set(threadId, sandboxId);
  hub.threadShells.set(threadId, row);
  handle.state.updateHubSandbox(sandboxId, (s) => {
    if (!s.threadIds.includes(threadId)) s.threadIds.push(threadId);
  });
}

async function setupHub(patch?: (cfg: SentinelConfig) => void) {
  const dir = tempDir();
  const vm = startFakeVm();
  const boat = new MiniBoatClient("sb-1");
  boat.urls.set("sb-1", vm.url);
  const cfg = makeConfig(dir, patch);
  const handle = createSentinelServer(cfg, boat, { startBackgroundLoops: false });
  cleanups.push(() => handle.stop());
  seedHubSandbox(handle, cfg, vm.url, "sb-1");
  return { dir, vm, boat, cfg, handle };
}

async function waitFor(cond: () => boolean, timeoutMs = 2_000): Promise<void> {
  const started = Date.now();
  while (!cond()) {
    if (Date.now() - started > timeoutMs) throw new Error("condition not met in time");
    await Bun.sleep(10);
  }
}

const overloaded = (sandboxId = "sb-1") => ({
  slot: `hub:${sandboxId}`,
  sandboxId,
  event: "overloaded" as const,
  detail: { reason: "oom-kill", oomKillsDelta: 1 },
});

type HubInternals = {
  threadShells: Map<string, Record<string, unknown>>;
  servedShellRow(threadId: string, row: Record<string, unknown>): Record<string, unknown>;
  sleepingThreadView(threadId: string, sandboxId: string): Record<string, unknown> | null;
  storeProjectionCache(threadId: string, projection: Record<string, unknown>): void;
  broadcastShellItem(item: Record<string, unknown>): void;
};
const internals = (handle: SentinelServerHandle) => handle.hub as unknown as HubInternals;
/** The chat's sidebar row as the Hub serves it now. */
const served = (handle: SentinelServerHandle, threadId: string) => {
  const hub = internals(handle);
  return hub.servedShellRow(threadId, hub.threadShells.get(threadId)!);
};
/** Records the sidebar rows the Hub broadcasts; returns those of one chat, oldest first. */
function captureBroadcastRows(handle: SentinelServerHandle) {
  const hub = internals(handle);
  const items: Array<Record<string, unknown>> = [];
  const broadcast = hub.broadcastShellItem.bind(hub);
  hub.broadcastShellItem = (item) => {
    items.push(item);
    broadcast(item);
  };
  return (threadId: string) =>
    items
      .filter((i) => i.kind === "thread.updated" && (i.thread as Record<string, unknown>).id === threadId)
      .map((i) => i.thread as Record<string, unknown>);
}
/** A gate and the function that opens it. */
function gate(): { promise: Promise<void>; open: () => void } {
  let open!: () => void;
  const promise = new Promise<void>((resolve) => (open = resolve));
  cleanups.push(() => open());
  return { promise, open };
}
/** The row the VM's T3 lists after the restart: the run it was in the middle of ended `interrupted`. */
const restartedRow = (row: Record<string, unknown>) => ({ ...row, status: "interrupted", activeRunId: null, activityRunStatus: null });

/** A WebSocket client of the Hub, paired like the T3 app (as `connectHubClient` in sentinel.test.ts). */
async function connectHubClient(handle: SentinelServerHandle, cfg: SentinelConfig) {
  const base = `http://127.0.0.1:${handle.server.port}`;
  const pairRes = await fetch(`${base}/api/pair`, {
    method: "POST",
    headers: { host: cfg.controlHost, authorization: `Bearer ${cfg.controlSecret}`, "content-type": "application/json" },
    body: JSON.stringify({ slot: "hub" }),
  });
  const { code } = (await pairRes.json()) as { code: string };
  const tokRes = await fetch(`${base}/oauth/token`, {
    method: "POST",
    headers: { host: cfg.hub!.host, "content-type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({ subject_token: code, client_label: "Mac" }),
  });
  const { access_token: bearer } = (await tokRes.json()) as { access_token: string };
  const tickRes = await fetch(`${base}/api/auth/websocket-ticket/rpc`, {
    method: "POST",
    headers: { host: cfg.hub!.host, authorization: `Bearer ${bearer}` },
  });
  const { ticket } = (await tickRes.json()) as { ticket: string };
  const ws = new WebSocket(`ws://127.0.0.1:${handle.server.port}/ws?wsTicket=${ticket}&orchestrationProtocol=2`, {
    headers: { host: cfg.hub!.host },
  } as unknown as string[]);
  cleanups.push(() => ws.close());
  const inbox: Array<Record<string, unknown>> = [];
  await new Promise<void>((resolve, reject) => {
    ws.addEventListener("open", () => resolve());
    ws.addEventListener("error", () => reject(new Error("hub ws failed")));
    ws.addEventListener("message", (ev) => inbox.push(JSON.parse(String(ev.data)) as Record<string, unknown>));
  });
  const exitOf = async (id: string) => {
    await waitFor(() => inbox.some((f) => f._tag === "Exit" && f.requestId === id), 5_000);
    return inbox.find((f) => f._tag === "Exit" && f.requestId === id)!.exit as { _tag: string };
  };
  const request = (id: string, tag: string, payload: unknown = {}) => ws.send(JSON.stringify({ _tag: "Request", id, tag, payload, headers: [] }));
  return { request, exitOf };
}

describe("a chat whose VM scales stays Working (served preparing, not interrupted)", () => {
  test("while an upsize that will continue it runs: sidebar row and open view show it preparing, through the post-wake window", async () => {
    const { handle, boat, vm } = await setupHub();
    const projectId = handle.state.getHub()!.projectIds["my-app"];
    seedThread(handle, "sb-1", threadRow("thread-live", projectId, true, { latestRunId: "run-thread-live" }));
    seedThread(handle, "sb-1", threadRow("thread-idle", projectId, false));
    internals(handle).storeProjectionCache("thread-live", {
      thread: { id: "thread-live" },
      runs: [{ id: "run-thread-live", ordinal: 1, status: "running" }],
      turnItems: [{ id: "item-1", runId: "run-thread-live", status: "running" }],
      visibleTurnItems: [],
      providerThreads: [{ id: "pt-1", pendingBackgroundTasks: [{ taskId: "bash:1", kind: "command" }] }],
    });
    const rowsOf = captureBroadcastRows(handle);
    const resume = gate();
    boat.resumeGate = resume.promise;

    const upsize = handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" });
    await waitFor(() => handle.state.getHubSandbox("sb-1")?.phase === "sleeping");

    // Sidebar: preparing (T3 puts it in Working), never the ended run; the Hub's stored row is untouched
    expect(served(handle, "thread-live")).toMatchObject({ status: "preparing", activityRunStatus: "preparing", activeRunId: null });
    expect(rowsOf("thread-live").at(-1)).toMatchObject({ status: "preparing", activityRunStatus: "preparing" });
    expect(internals(handle).threadShells.get("thread-live")).toMatchObject({ status: "running", activeRunId: "run-thread-live" });
    expect(served(handle, "thread-idle").status).toBe("idle");
    // Open view: the run is preparing (not interrupted), its dead items ended, no dead background work
    const view = internals(handle).sleepingThreadView("thread-live", "sb-1")!;
    expect((view.runs as Array<Record<string, unknown>>).find((r) => r.id === "run-thread-live")?.status).toBe("preparing");
    expect((view.turnItems as Array<Record<string, unknown>>).find((i) => i.id === "item-1")?.status).toBe("interrupted");
    expect((view.providerThreads as Array<Record<string, unknown>>)[0].pendingBackgroundTasks).toEqual([]);

    // Up again, the VM lists the old run interrupted until the continue lands: still served preparing
    vm.threads.push(restartedRow(internals(handle).threadShells.get("thread-live")!), internals(handle).threadShells.get("thread-idle")!);
    const dispatch = gate();
    vm.ctl.dispatchGate = dispatch.promise;
    resume.open();
    await waitFor(() => vm.dispatches.length === 1);
    expect(internals(handle).threadShells.get("thread-live")?.status).toBe("interrupted");
    expect(handle.state.getHubSandbox("sb-1")?.phase).toBe("running");
    expect(served(handle, "thread-live")).toMatchObject({ status: "preparing", activityRunStatus: "preparing" });

    // The continue landed: the VM's own row (its new run) follows; the Hub broadcasts no stale interrupted row
    dispatch.open();
    expect((await upsize).ok).toBe(true);
    expect(rowsOf("thread-live").some((r) => r.status === "interrupted")).toBe(false);
  });

  test("resizing a VM already asleep moves the chat it stopped mid-run from interrupted back to Working", async () => {
    const { handle, boat } = await setupHub();
    seedThread(handle, "sb-1", threadRow("thread-live", handle.state.getHub()!.projectIds["my-app"], true));
    await handle.hub!.sleepHubSandbox("sb-1");
    expect(served(handle, "thread-live").status).toBe("interrupted");
    const rowsOf = captureBroadcastRows(handle);
    const resume = gate();
    boat.resumeGate = resume.promise;
    const upsize = handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "manual" });
    await waitFor(() => rowsOf("thread-live").length > 0);
    expect(rowsOf("thread-live").at(-1)).toMatchObject({ status: "preparing", activityRunStatus: "preparing" });
    resume.open();
    expect((await upsize).ok).toBe(true);
  });

  test("autoContinue false: the chat is shown interrupted while the VM scales, as before", async () => {
    const { handle, boat } = await setupHub((cfg) => {
      cfg.boat.autoUpsize = { to: "xlarge", autoContinue: false, sustainSecs: 5 };
    });
    seedThread(handle, "sb-1", threadRow("thread-live", handle.state.getHub()!.projectIds["my-app"], true));
    const resume = gate();
    boat.resumeGate = resume.promise;
    const upsize = handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test", autoContinue: false });
    await waitFor(() => handle.state.getHubSandbox("sb-1")?.phase === "sleeping");
    expect(served(handle, "thread-live")).toMatchObject({ status: "interrupted", activityRunStatus: null });
    resume.open();
    expect((await upsize).ok).toBe(true);
  });

  test("a failed upsize shows the chat interrupted again, and says so to the sidebar", async () => {
    const { handle, boat } = await setupHub();
    seedThread(handle, "sb-1", threadRow("thread-live", handle.state.getHub()!.projectIds["my-app"], true));
    const rowsOf = captureBroadcastRows(handle);
    const resume = gate();
    boat.resumeGate = resume.promise;
    boat.resume = async () => {
      await resume.promise;
      throw new Error("capacity unavailable");
    };
    const upsize = handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" }).catch((err: unknown) => err);
    await waitFor(() => handle.state.getHubSandbox("sb-1")?.phase === "sleeping");
    expect(served(handle, "thread-live").status).toBe("preparing");
    resume.open();
    await upsize;
    expect(handle.state.getHubSandbox("sb-1")?.phase).toBe("sleeping");
    expect(served(handle, "thread-live")).toMatchObject({ status: "interrupted", activityRunStatus: null });
    expect(rowsOf("thread-live").at(-1)).toMatchObject({ status: "interrupted" });
  });

  test("a continue the VM refuses shows that chat interrupted; the others stay preparing until theirs lands", async () => {
    const { handle, boat, vm } = await setupHub();
    const projectId = handle.state.getHub()!.projectIds["my-app"];
    seedThread(handle, "sb-1", threadRow("thread-a", projectId, true));
    seedThread(handle, "sb-1", threadRow("thread-b", projectId, true));
    vm.failDispatches.add("thread-b");
    const rowsOf = captureBroadcastRows(handle);
    const resume = gate();
    boat.resumeGate = resume.promise;
    const dispatch = gate();
    vm.ctl.dispatchGate = dispatch.promise;
    const upsize = handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" });
    await waitFor(() => handle.state.getHubSandbox("sb-1")?.phase === "sleeping");
    for (const tid of ["thread-a", "thread-b"]) vm.threads.push(restartedRow(internals(handle).threadShells.get(tid)!));
    resume.open();
    await waitFor(() => vm.dispatches.length === 1);
    dispatch.open();
    const result = await upsize;
    expect(result.ok && Object.keys(result.continueErrors)).toEqual(["thread-b"]);
    expect(served(handle, "thread-b")).toMatchObject({ status: "interrupted" });
    expect(rowsOf("thread-b").at(-1)).toMatchObject({ status: "interrupted" });
    expect(rowsOf("thread-a").some((r) => r.status === "interrupted")).toBe(false);
  });

  test("a message sent while the VM scales (a steer, as the app sends to a preparing run) is held and delivered once it is up", async () => {
    const { handle, boat, vm, cfg } = await setupHub();
    seedThread(handle, "sb-1", threadRow("thread-live", handle.state.getHub()!.projectIds["my-app"], true));
    const client = await connectHubClient(handle, cfg);
    const resume = gate();
    boat.resumeGate = resume.promise;
    const upsize = handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" });
    await waitFor(() => handle.state.getHubSandbox("sb-1")?.phase === "sleeping");
    expect(served(handle, "thread-live").status).toBe("preparing");

    // The composer of a chat shown preparing steers (`resolveComposerDispatchMode`); T3 starts it as a
    // new turn when no run is active (`resolveDeliveryIntent`)
    const steer = {
      type: "message.dispatch",
      commandId: "cmd-steer",
      createdBy: "user",
      creationSource: "web",
      threadId: "thread-live",
      messageId: "msg-steer",
      text: "Also check the logs",
      attachments: [],
      deliveryIntent: "steer",
      dispatchMode: { type: "start_immediately" },
    };
    client.request("send", "orchestration.dispatchCommand", steer);
    expect((await client.exitOf("send"))._tag).toBe("Success");
    expect(boat.resumed).toEqual([]);
    expect(served(handle, "thread-live").status).toBe("preparing");

    resume.open();
    expect((await upsize).ok).toBe(true);
    await waitFor(() => vm.dispatches.some((d) => d.messageId === "msg-steer"));
    expect(vm.dispatches.find((d) => d.messageId === "msg-steer")).toMatchObject({ deliveryIntent: "steer", text: "Also check the logs" });
    expect(boat.resumed).toHaveLength(1);
  });

  test("Stop while the VM scales cancels that chat's continue: answered at once, shown interrupted, never continued", async () => {
    const { handle, boat, vm, cfg } = await setupHub();
    const projectId = handle.state.getHub()!.projectIds["my-app"];
    seedThread(handle, "sb-1", threadRow("thread-live", projectId, true));
    seedThread(handle, "sb-1", threadRow("thread-other", projectId, true));
    const client = await connectHubClient(handle, cfg);
    const resume = gate();
    boat.resumeGate = resume.promise;
    const upsize = handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" });
    await waitFor(() => handle.state.getHubSandbox("sb-1")?.phase === "sleeping");

    client.request("stop", "orchestration.dispatchCommand", {
      type: "run.interrupt",
      commandId: "cmd-stop",
      threadId: "thread-live",
      runId: "run-thread-live",
    });
    expect((await client.exitOf("stop"))._tag).toBe("Success");
    expect(boat.resumed).toEqual([]);
    expect(served(handle, "thread-live")).toMatchObject({ status: "interrupted" });
    expect(served(handle, "thread-other").status).toBe("preparing");

    resume.open();
    const result = await upsize;
    expect(result.ok && result.continuedThreadIds).toEqual(["thread-other"]);
    expect(vm.dispatches.map((d) => d.threadId)).toEqual(["thread-other"]);
    expect(vm.commandTypes).not.toContain("run.interrupt");
  });
});

test("Stop while that chat's continue is being sent goes to the VM (the continue may already run there)", async () => {
  const { handle, boat, vm, cfg } = await setupHub();
  seedThread(handle, "sb-1", threadRow("thread-live", handle.state.getHub()!.projectIds["my-app"], true));
  const client = await connectHubClient(handle, cfg);
  const dispatch = gate();
  vm.ctl.dispatchGate = dispatch.promise;
  const upsize = handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" });
  await waitFor(() => vm.dispatches.length === 1);
  client.request("stop", "orchestration.dispatchCommand", {
    type: "run.interrupt",
    commandId: "cmd-stop-late",
    threadId: "thread-live",
    runId: "run-thread-live",
  });
  // Forwarded to the VM, which answers it (the Hub does not claim to have cancelled a continue it is sending)
  expect((await client.exitOf("stop"))._tag).toBe("Success");
  expect(vm.commandTypes).toContain("run.interrupt");
  dispatch.open();
  const result = await upsize;
  expect(result.ok && result.continuedThreadIds).toEqual(["thread-live"]);
  expect(boat.resumed).toHaveLength(1);
});

describe("watchdog autoUpsize propagation", () => {
  test("wake writes resolved thresholds to watchdog boot secrets and omits them at target size", async () => {
    const { handle, boat } = await setupHub();
    handle.state.updateHubSandbox("sb-1", (s) => {
      s.phase = "sleeping";
    });
    await handle.hub!.wakeHubSandbox("sb-1");

    const bootSecrets = () =>
      boat.uploads
        .filter((u) => u.remotePath === "~/.t3-sentinel/boot-secrets.json" && u.content)
        .map((u) => JSON.parse(u.content!) as Record<string, unknown>);
    expect(bootSecrets().at(-1)?.autoUpsize).toEqual({
      to: "xlarge",
      minAvailableMemPct: 15,
      minLoadPerCpu: 2,
      highLoadPerCpu: 3,
      sustainSecs: 5,
      onOomKill: true,
      autoContinue: true,
    });

    handle.state.updateHubSandbox("sb-1", (s) => {
      s.size = "xlarge";
      s.phase = "sleeping";
    });
    await handle.hub!.wakeHubSandbox("sb-1");
    expect(bootSecrets().at(-1)).not.toHaveProperty("autoUpsize");
  });
});

describe("t3.autoUpdateOnWake", () => {
  const provisionScript = (boat: MiniBoatClient) => boat.execScripts.filter((c) => c.includes("provision-base.sh")).at(-1);
  async function wakeWith(patch: (cfg: SentinelConfig) => void, bakedVersion?: string, latestRelease = "latest") {
    const setup = await setupHub((c) => {
      c.boat.autoUpsize = undefined;
      patch(c);
    });
    // The release lookup on the Hub; "latest" means it failed
    (setup.handle.hub as unknown as { lifecycle: { resolveLatestT3Version: () => Promise<string> } }).lifecycle.resolveLatestT3Version =
      async () => latestRelease;
    if (bakedVersion) setup.handle.state.setBake("base", { snapshot: "base-t3", t3Version: bakedVersion, bakedAt: new Date().toISOString() });
    setup.handle.state.updateHubSandbox("sb-1", (s) => {
      s.phase = "sleeping";
    });
    await setup.handle.hub!.wakeHubSandbox("sb-1");
    return setup;
  }

  test("a woken VM is moved to the newest release fresh chats get, never to the older baked one", async () => {
    const { boat } = await wakeWith((c) => {
      c.t3 = { ...c.t3, version: "latest", channel: "nightly", autoUpdateOnWake: true };
    }, "t3 v0.1.14-nightly.20261130.5508", "0.1.14-nightly.20261202.5597");
    const script = provisionScript(boat);
    expect(script).toContain("T3_VERSION='0.1.14-nightly.20261202.5597'");
    expect(script).toContain("T3_NO_DOWNGRADE=1");
    expect(script).not.toContain("T3_SKIP_LATEST_UPDATE");
  });

  test("when the release lookup fails the woken VM keeps its version", async () => {
    const { boat } = await wakeWith((c) => {
      c.t3 = { ...c.t3, version: "latest", channel: "nightly", autoUpdateOnWake: true };
    }, "t3 v0.1.14-nightly.20261130.5508", "latest");
    const script = provisionScript(boat);
    expect(script ?? "").not.toContain("T3_NO_DOWNGRADE");
    expect(script ?? "").not.toContain("T3_VERSION='0.1.14-nightly.20261130.5508'");
  });

  test("an exact t3.version wins over the baked one", async () => {
    const { boat } = await wakeWith((c) => {
      c.t3 = { ...c.t3, version: "0.1.15", autoUpdateOnWake: true };
    }, "t3 v0.1.14");
    expect(provisionScript(boat)).toContain("T3_VERSION='0.1.15'");
  });

  test("off by default: a wake with nothing to refresh does not reprovision", async () => {
    const { boat } = await wakeWith(() => {}, "t3 v0.1.14");
    expect(provisionScript(boat)).toBeUndefined();
  });
});

describe("Hub automatic sandbox upsize", () => {
  test("overloaded event stops, persists the new size, resumes the same sandbox, and continues only interrupted top-level chats", async () => {
    const { handle, boat, vm, cfg, dir } = await setupHub();
    const projectId = handle.state.getHub()!.projectIds["my-app"];
    seedThread(handle, "sb-1", threadRow("thread-live", projectId, true));
    seedThread(handle, "sb-1", threadRow("thread-idle", projectId, false));
    seedThread(handle, "sb-1", threadRow("thread-archived", projectId, true, { archivedAt: new Date().toISOString() }));
    seedThread(handle, "sb-1", threadRow("thread-child", projectId, true, {
      lineage: { parentThreadId: "thread-live", relationshipToParent: "subagent", rootThreadId: "thread-live" },
    }));

    await handle.hub!.handleWatchdogEvent(overloaded());

    expect(boat.stopped).toEqual(["sb-1"]);
    expect(boat.resumed).toEqual([{ id: "sb-1", size: "xlarge" }]);
    const record = handle.state.getHubSandbox("sb-1")!;
    expect(record).toMatchObject({ size: "xlarge", upsizedFrom: "large", phase: "running" });
    expect(typeof record.upsizedAt).toBe("string");

    const continuations = vm.dispatches.filter((d) => d.type === "message.dispatch");
    expect(continuations).toHaveLength(1);
    const sent = continuations[0];
    expect(sent.threadId).toBe("thread-live");
    expect(sent.commandId).toBe(`cmd_upsize_continue_sb-1_thread-live_${record.upsizedAt}`);
    expect(sent.messageId).toBe(`msg_upsize_continue_sb-1_thread-live_${record.upsizedAt}`);
    expect(sent.dispatchMode).toEqual({ type: "start_immediately" });
    expect(sent.deliveryIntent).toBe("auto");
    expect(sent.createdBy).toBe("agent");
    expect(sent.creationSource).toBe("mcp");
    expect(String(sent.text)).toContain("large");
    expect(String(sent.text)).toContain("xlarge");
    expect(String(sent.text)).toContain("git status");

    // State normalization after a Hub restart keeps the upsize provenance and guard.
    const reloaded = new StateStore(dir, cfg);
    expect(reloaded.getHubSandbox("sb-1")).toMatchObject({ size: "xlarge", upsizedFrom: "large", upsizedAt: record.upsizedAt });
  });

  test("a cancelled chat with orphaned background tasks is not continued after the upsize (2026-11-30)", async () => {
    const { handle, vm } = await setupHub();
    const projectId = handle.state.getHub()!.projectIds["my-app"];
    seedThread(handle, "sb-1", threadRow("thread-live", projectId, true));
    seedThread(handle, "sb-1", threadRow("thread-cancelled", projectId, false, {
      status: "cancelled",
      pendingBackgroundTasks: [{ taskId: "exec:0#32f2", kind: "command" }],
    }));
    const result = await handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" });
    expect(result.ok && result.continuedThreadIds).toEqual(["thread-live"]);
    expect(vm.dispatches.map((d) => d.threadId)).toEqual(["thread-live"]);
  });

  test("a provider that cannot resize is never stopped for an upsize (Daytona)", async () => {
    const { handle, boat } = await setupHub();
    seedThread(handle, "sb-1", threadRow("thread-live", handle.state.getHub()!.projectIds["my-app"], true));
    const provider = (handle.hub as unknown as { boat: { resizable?: boolean } }).boat;
    Object.defineProperty(provider, "resizable", { value: false });
    const result = await handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" });
    expect(result).toMatchObject({ ok: false, skipped: "unsupported-provider" });
    expect(boat.stopped).toEqual([]);
    expect(boat.resumed).toEqual([]);
    expect(handle.state.getHubSandbox("sb-1")?.size).toBe("large");
    expect(handle.state.getHubSandbox("sb-1")?.upsizedAt).toBeFalsy();
  });

  test("autoContinue false performs the resize without dispatching a continuation", async () => {
    const { handle, boat, vm } = await setupHub((cfg) => {
      cfg.boat.autoUpsize = { to: "xlarge", autoContinue: false, sustainSecs: 5 };
    });
    seedThread(handle, "sb-1", threadRow("thread-live", handle.state.getHub()!.projectIds["my-app"], true));
    await handle.hub!.handleWatchdogEvent(overloaded());
    expect(boat.resumed).toEqual([{ id: "sb-1", size: "xlarge" }]);
    expect(vm.dispatches.filter((d) => d.type === "message.dispatch")).toEqual([]);
  });

  test("a failing continuation dispatch is recorded while other chats still continue", async () => {
    const { handle, vm } = await setupHub();
    const projectId = handle.state.getHub()!.projectIds["my-app"];
    seedThread(handle, "sb-1", threadRow("thread-a", projectId, true));
    seedThread(handle, "sb-1", threadRow("thread-b", projectId, true));
    vm.failDispatches.add("thread-b");

    const result = await handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" });
    expect(result.ok).toBe(true);
    if (result.ok) {
      expect(result.continuedThreadIds).toEqual(["thread-a"]);
      expect(Object.keys(result.continueErrors)).toEqual(["thread-b"]);
      expect(result.continueErrors["thread-b"]).toContain("injected dispatch failure");
    }
    expect(vm.dispatches.map((d) => d.threadId).sort()).toEqual(["thread-a", "thread-b"]);
  });

  test("per-repo autoUpsize false ignores overloaded events even when enabled globally", async () => {
    const { handle, boat } = await setupHub((cfg) => {
      cfg.projects["my-app"].autoUpsize = false;
    });
    await handle.hub!.handleWatchdogEvent(overloaded());
    expect(boat.stopped).toEqual([]);
    expect(boat.resumed).toEqual([]);
    expect(handle.state.getHubSandbox("sb-1")!.size).toBe("large");
  });

  test("at most one automatic upsize: a second overloaded event is skipped", async () => {
    const { handle, boat } = await setupHub();
    await handle.hub!.handleWatchdogEvent(overloaded());
    await handle.hub!.handleWatchdogEvent(overloaded());
    expect(boat.stopped).toEqual(["sb-1"]);
    expect(boat.resumed).toEqual([{ id: "sb-1", size: "xlarge" }]);
  });

  test("simultaneous overloaded events share one in-flight resize", async () => {
    const { handle, boat } = await setupHub();
    await Promise.all([handle.hub!.handleWatchdogEvent(overloaded()), handle.hub!.handleWatchdogEvent(overloaded())]);
    expect(boat.stopped).toEqual(["sb-1"]);
    expect(boat.resumed).toEqual([{ id: "sb-1", size: "xlarge" }]);
  });

  test("direct upsize skips cleanly when already at target size or already upsized without force", async () => {
    const { handle, boat } = await setupHub();
    const first = await handle.hub!.upsizeHubSandbox("sb-1", "large", { trigger: "test" });
    expect(first).toMatchObject({ ok: false, skipped: "already-target-size" });
    const second = await handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" });
    expect(second.ok).toBe(true);
    const third = await handle.hub!.upsizeHubSandbox("sb-1", "xxlarge", { trigger: "test" });
    expect(third).toMatchObject({ ok: false, skipped: "already-upsized" });
    expect(boat.resumed).toEqual([{ id: "sb-1", size: "xlarge" }]);
  });
});

describe("resume after a stop that is still stopping", () => {
  test("upsize waits until Boat reports the stopped VM `stopped`, then resumes it once at the target size", async () => {
    const { handle, boat } = await setupHub();
    handle.hub!.stopSettlePollMs = 5;
    boat.stopPolls = 3;
    seedThread(handle, "sb-1", threadRow("thread-live", handle.state.getHub()!.projectIds["my-app"], true));

    await handle.hub!.handleWatchdogEvent(overloaded());

    expect(boat.stopped).toEqual(["sb-1"]);
    expect(boat.resumeRefusals).toBe(0);
    expect(boat.resumed).toEqual([{ id: "sb-1", size: "xlarge" }]);
    expect(handle.state.getHubSandbox("sb-1")).toMatchObject({ size: "xlarge", upsizedFrom: "large", phase: "running" });
    expect(handle.state.getHubSandbox("sb-1")!.wakeFailure ?? null).toBeNull();
  });

  test("boat-api: upsize also waits while the REST API reports the stopped VM `archiving` (2026-11-29: 409 sandbox_stopping)", async () => {
    const { handle, boat } = await setupHub();
    handle.hub!.stopSettlePollMs = 5;
    boat.stopPolls = 3;
    boat.stoppingState = "archiving";

    await handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" });

    expect(boat.stopped).toEqual(["sb-1"]);
    expect(boat.resumeRefusals).toBe(0);
    expect(boat.resumed).toEqual([{ id: "sb-1", size: "xlarge" }]);
    expect(handle.state.getHubSandbox("sb-1")!.wakeFailure ?? null).toBeNull();
  });

  test("a VM stuck stopping fails the upsize without resuming, keeps its size and records no wake failure", async () => {
    const { handle, boat } = await setupHub();
    handle.hub!.stopSettlePollMs = 5;
    handle.hub!.stopSettleTimeoutMs = 60;
    boat.stopPolls = Number.POSITIVE_INFINITY;

    await expect(handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" })).rejects.toThrow(
      "Sandbox sb-1 is still stopping after 0s",
    );

    expect(boat.stopped).toEqual(["sb-1"]);
    expect(boat.resumed).toEqual([]);
    expect(boat.resumeRefusals).toBe(0);
    const record = handle.state.getHubSandbox("sb-1")!;
    expect(record).toMatchObject({ size: "large", phase: "sleeping" });
    expect(record.upsizedAt ?? null).toBeNull();
    expect(record.wakeFailure ?? null).toBeNull();
  });

  test("a wake that arrives while the upsize waits for the stop resumes at the target size", async () => {
    const { handle, boat } = await setupHub();
    handle.hub!.stopSettlePollMs = 5;
    boat.stopPolls = 10;

    const upsize = handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" });
    await waitFor(() => boat.stopped.length > 0 && handle.state.getHubSandbox("sb-1")!.phase === "sleeping");
    const wake = handle.hub!.wakeHubSandbox("sb-1");
    const [result] = await Promise.all([upsize, wake]);

    expect(result.ok).toBe(true);
    expect(boat.resumed).toEqual([{ id: "sb-1", size: "xlarge" }]);
    expect(handle.state.getHubSandbox("sb-1")).toMatchObject({ size: "xlarge", phase: "running" });
  });

  test("a wake right after a sleep retries the refused resume once the stop finishes", async () => {
    const { handle, boat } = await setupHub();
    handle.hub!.stopSettlePollMs = 5;
    boat.stopPolls = 3;

    await handle.hub!.sleepHubSandbox("sb-1");
    expect(handle.state.getHubSandbox("sb-1")!.phase).toBe("sleeping");
    await handle.hub!.wakeHubSandbox("sb-1");

    expect(boat.resumeRefusals).toBe(1);
    expect(boat.resumed).toEqual([{ id: "sb-1", size: "large" }]);
    const record = handle.state.getHubSandbox("sb-1")!;
    expect(record.phase).toBe("running");
    expect(record.wakeFailure ?? null).toBeNull();
  });

  test("an already stopped VM or a failing `info` adds no wait", async () => {
    const { handle, boat } = await setupHub();
    handle.hub!.stopSettlePollMs = 60_000;
    const started = Date.now();
    const first = await handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" });
    expect(first.ok).toBe(true);

    boat.info = async () => {
      throw new Error("boat info failed");
    };
    const second = await handle.hub!.upsizeHubSandbox("sb-1", "xxlarge", { trigger: "test", force: true });
    expect(second.ok).toBe(true);
    expect(Date.now() - started).toBeLessThan(5_000);
    expect(boat.resumed).toEqual([
      { id: "sb-1", size: "xlarge" },
      { id: "sb-1", size: "xxlarge" },
    ]);
  });
});

describe("manual Control API resize", () => {
  test("POST /api/hub/sandboxes/:id/resize validates input, returns 404, resizes, and force allows another resize", async () => {
    const { handle, boat, cfg } = await setupHub();
    const base = `http://127.0.0.1:${handle.server.port}`;
    const post = (sandboxId: string, body: unknown) =>
      fetch(`${base}/api/hub/sandboxes/${encodeURIComponent(sandboxId)}/resize`, {
        method: "POST",
        headers: { host: cfg.controlHost, authorization: `Bearer ${cfg.controlSecret}`, "content-type": "application/json" },
        body: JSON.stringify(body),
      });

    const missing = await post("sb-1", {});
    expect(missing.status).toBe(400);
    const badFlag = await post("sb-1", { size: "xlarge", autoContinue: "yes" });
    expect(badFlag.status).toBe(400);
    const badJson = await fetch(`${base}/api/hub/sandboxes/sb-1/resize`, {
      method: "POST",
      headers: { host: cfg.controlHost, authorization: `Bearer ${cfg.controlSecret}`, "content-type": "application/json" },
      body: "{not-json",
    });
    expect(badJson.status).toBe(400);
    const unknown = await post("missing-sb", { size: "xlarge" });
    expect(unknown.status).toBe(404);
    const unauthorized = await fetch(`${base}/api/hub/sandboxes/sb-1/resize`, {
      method: "POST",
      headers: { host: cfg.controlHost, "content-type": "application/json" },
      body: JSON.stringify({ size: "xlarge" }),
    });
    expect(unauthorized.status).toBe(401);

    const first = await post("sb-1", { size: "xlarge", autoContinue: false });
    expect(first.status).toBe(200);
    expect(await first.json()).toMatchObject({ ok: true, previousSize: "large", targetSize: "xlarge", continuedThreadIds: [] });
    expect(boat.resumed).toEqual([{ id: "sb-1", size: "xlarge" }]);

    // force:true in the Control API bypasses the one-automatic-upsize guard.
    const second = await post("sb-1", { size: "xxlarge", autoContinue: false });
    expect(second.status).toBe(200);
    expect(await second.json()).toMatchObject({ ok: true, previousSize: "xlarge", targetSize: "xxlarge" });
    expect(boat.stopped).toEqual(["sb-1", "sb-1"]);
    expect(boat.resumed).toEqual([
      { id: "sb-1", size: "xlarge" },
      { id: "sb-1", size: "xxlarge" },
    ]);
    expect(handle.state.getHubSandbox("sb-1")).toMatchObject({ size: "xxlarge", upsizedFrom: "xlarge" });
  });
});

describe("Hub sandbox pause reasons", () => {
  test("persist idle, watchdog-backstop, external-stop and settled-park reasons, and clear them on wake", async () => {
    const { handle, boat, cfg, dir } = await setupHub();
    const projectId = handle.state.getHub()!.projectIds["my-app"];
    const row = threadRow("thread-rest", projectId, false);
    seedThread(handle, "sb-1", row);

    await handle.hub!.handleWatchdogEvent({ slot: "hub:sb-1", sandboxId: "sb-1", event: "idle" });
    expect(handle.state.getHubSandbox("sb-1")?.sleepReason).toBe("Paused after inactivity (idle timeout)");
    const reloaded = new StateStore(dir, cfg);
    expect(reloaded.getHubSandbox("sb-1")?.sleepReason).toBe("Paused after inactivity (idle timeout)");

    await handle.hub!.wakeHubSandbox("sb-1");
    expect(handle.state.getHubSandbox("sb-1")?.sleepReason ?? null).toBeNull();

    await handle.hub!.handleWatchdogEvent({
      slot: "hub:sb-1",
      sandboxId: "sb-1",
      event: "idle",
      detail: { reason: "t3-unreachable" },
    });
    expect(handle.state.getHubSandbox("sb-1")?.sleepReason).toBe(
      "T3 server inside the VM became unreachable (watchdog backstop)",
    );

    await handle.hub!.wakeHubSandbox("sb-1");
    expect(handle.state.getHubSandbox("sb-1")?.sleepReason ?? null).toBeNull();

    const remote = boat.sandboxes.get("sb-1")!;
    remote.state = "stopped";
    remote.stoppedAt = new Date().toISOString();
    await handle.lifecycle.reaperTick();
    expect(handle.state.getHubSandbox("sb-1")?.sleepReason).toBe("Stopped externally in Boat (or by watchdog backstop)");

    row.settledAt = new Date().toISOString();
    expect(await handle.hub!.parkHubSandbox("sb-1", { trigger: "watchdog all-archived" })).toBe(true);
    expect(handle.state.getHubSandbox("sb-1")).toMatchObject({
      parkedAt: expect.any(String),
      sleepReason: "Settled (all chats settled; VM parked)",
    });

    await handle.hub!.wakeHubSandbox("sb-1");
    expect(handle.state.getHubSandbox("sb-1")?.sleepReason ?? null).toBeNull();
  });

  test("an in-flight upsize records the scaling reason and replaces the sleeping notice while the VM resumes", async () => {
    const { handle, boat } = await setupHub();
    seedThread(handle, "sb-1", threadRow("thread-scale", handle.state.getHub()!.projectIds["my-app"], false));
    let releaseResume!: () => void;
    boat.resumeGate = new Promise<void>((resolve) => {
      releaseResume = resolve;
    });

    const upsize = handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test-trigger", autoContinue: false });
    await waitFor(() => handle.state.getHubSandbox("sb-1")?.phase === "sleeping");

    expect(handle.state.getHubSandbox("sb-1")?.sleepReason).toBe("Scaling VM from large to xlarge (test-trigger)");
    const notice = (
      handle.hub as unknown as { sleepNotice(sandboxId: string): { summary: string; detail?: string } }
    ).sleepNotice("sb-1");
    expect(notice.summary).toBe("Scaling this chat's VM from large to xlarge…");
    expect(notice.detail).toBe("Trigger: test-trigger. The same disk, worktree, and chat history will resume automatically.");

    releaseResume();
    expect((await upsize).ok).toBe(true);
    expect(handle.state.getHubSandbox("sb-1")?.sleepReason ?? null).toBeNull();
  });
});

describe("Hub VM health (observational)", () => {
  const status = async (handle: SentinelServerHandle) => {
    const mcp = (handle.hub as unknown as { mcp: { dispatchTool(name: string, args: Record<string, unknown>, caller: unknown): Promise<Record<string, unknown>> } }).mcp;
    const out = await mcp.dispatchTool("sentinel_status", {}, { clientId: "test", scope: "full-access" });
    return (out.sandboxes as Array<Record<string, unknown>>).find((s) => s.sandboxId === "sb-1")!;
  };
  const heartbeat = (health: unknown) => ({
    slot: "hub:sb-1",
    sandboxId: "sb-1",
    event: "heartbeat" as const,
    detail: { activeThreads: 1, liveAgents: 1, cpuLoad: 0.1, health },
  });
  const quietChat = {
    threadId: "thread-q",
    subagent: false,
    status: "running",
    activityRunStatus: "running",
    updatedAgeSecs: 200 * 60,
    itemCount: 12,
    blockedOnThreadWait: false,
    tasks: [],
    commands: {
      agentPid: 10,
      agentComm: "claude",
      count: 1,
      dCount: 1,
      cpuSecs: 0,
      top: [{ pid: 11, comm: "bun", cmd: "bun test --token sekret-value", ageSecs: 9000, cpuSecs: 0, state: "D", rssMb: 700 }],
    },
  };
  const health = {
    v: 1,
    windowSecs: 60,
    vm: { cpus: 8, load1PerCpu: 0.3, memAvailPct: 55, io: { someAvg60: 1, someAvg300: 2, fullAvg60: 0, fullAvg300: 1 } },
    chats: [quietChat],
  };

  test("a heartbeat's health shows in sentinel_status, redacted, and never reaches state.json or changes the VM", async () => {
    const { handle, boat, dir } = await setupHub();
    const projectId = handle.state.getHub()!.projectIds["my-app"];
    seedThread(handle, "sb-1", threadRow("thread-q", projectId, true, { title: "Fix flaky test" }));
    handle.state.updateHubSandbox("sb-1", (s) => {
      s.lastHeartbeatAt = "2026-01-01T00:00:00.000Z";
    });
    const lines: string[] = [];
    const origLog = console.log;
    console.log = (...args: unknown[]) => void lines.push(args.map(String).join(" "));
    try {
      await handle.hub!.handleWatchdogEvent(heartbeat(health));
    } finally {
      console.log = origLog;
    }
    expect(handle.state.getHubSandbox("sb-1")!.lastHeartbeatAt).not.toBe("2026-01-01T00:00:00.000Z");
    expect(lines.filter((l) => l.startsWith("[vm-health]")).map((l) => l.split(" | ")[0])).toEqual([
      "[vm-health] vm sb-1 (my-app) new -> ok",
      "[vm-health] chat sb-1/thread-q new -> quiet-command: no progress 200m; 1 command(s) used 0.0% of a core over 60s",
    ]);

    const sb = await status(handle);
    expect(sb.health).toMatchObject({
      class: "ok",
      size: "large",
      canUpsize: true,
      memAvailPct: 55,
      chats: [{ threadId: "thread-q", title: "Fix flaky test", class: "quiet-command", minsWithoutProgress: 200, topCommand: "bun test --token <redacted>" }],
    });
    expect(JSON.stringify(sb)).not.toContain("sekret");
    expect(readFileSync(join(dir, "state.json"), "utf8")).not.toContain("bun test");
    // Observational only
    expect(handle.state.getHubSandbox("sb-1")!.phase).toBe("running");
    expect(boat.stopped).toEqual([]);
  });

  test("a malformed or missing health still records the heartbeat, as unknown", async () => {
    const { handle } = await setupHub();
    handle.state.updateHubSandbox("sb-1", (s) => {
      s.lastHeartbeatAt = "2026-01-01T00:00:00.000Z";
    });
    await handle.hub!.handleWatchdogEvent(heartbeat({ v: 1, vm: "nope", chats: 7 }));
    expect(handle.state.getHubSandbox("sb-1")!.lastHeartbeatAt).not.toBe("2026-01-01T00:00:00.000Z");
    expect((await status(handle)).health).toMatchObject({ class: "unknown", reason: "no health facts", chats: [] });

    await handle.hub!.handleWatchdogEvent({ slot: "hub:sb-1", sandboxId: "sb-1", event: "heartbeat" });
    expect((await status(handle)).health).toMatchObject({ class: "unknown", chats: [] });
  });

  test("a wake forgets the VM's health; a sleeping VM shows none", async () => {
    const { handle } = await setupHub();
    await handle.hub!.handleWatchdogEvent(heartbeat(health));
    expect(((await status(handle)).health as { chats: unknown[] }).chats).toHaveLength(1);

    await handle.hub!.handleWatchdogEvent({ slot: "hub:sb-1", sandboxId: "sb-1", event: "idle" });
    expect((await status(handle)).health).toBeUndefined();
    handle.hub!.sweepVmHealth();
    await handle.hub!.wakeHubSandbox("sb-1");
    expect((await status(handle)).health).toMatchObject({ class: "unknown", chats: [] });
  });
});

describe("Hub sandbox races found by the TLA+ model (tla/HubSandbox.tla, tla/ThreadBinding.tla)", () => {
  type RaceInternals = {
    inFlightWakes: Map<string, Promise<HubSandboxRecord>>;
    bridges: Map<string, unknown>;
    threadToSandbox: Map<string, string>;
    bindThreadToSandbox(threadId: string, sandboxId: string): void;
    ensureBridgeOpen(sb: HubSandboxRecord, timeoutMs?: number): Promise<unknown>;
  };
  const raw = (handle: SentinelServerHandle) => handle.hub as unknown as RaceInternals;

  test("wakes asked for during a sleep join one wake that resumes after the pause", async () => {
    const { boat, handle } = await setupHub();
    let releaseStop!: () => void;
    const realStop = boat.stop.bind(boat);
    boat.stop = async (id: string) => {
      await new Promise<void>((r) => (releaseStop = r));
      return realStop(id);
    };
    const sleeping = handle.hub!.sleepHubSandbox("sb-1");
    await waitFor(() => !!releaseStop);
    const wakes = [handle.hub!.wakeHubSandbox("sb-1"), handle.hub!.wakeHubSandbox("sb-1")];
    releaseStop();
    await sleeping;
    const [a, b] = await Promise.all(wakes);
    expect(a.phase).toBe("running");
    expect(b.phase).toBe("running");
    expect(boat.resumed).toHaveLength(1);
    expect(handle.state.getHubSandbox("sb-1")!.phase).toBe("running");
  });

  test("a destroy waits for the wake in flight before deleting the VM", async () => {
    const { boat, handle } = await setupHub();
    await handle.hub!.sleepHubSandbox("sb-1");
    let releaseResume!: () => void;
    boat.resumeGate = new Promise<void>((r) => (releaseResume = r));
    const wake = handle.hub!.wakeHubSandbox("sb-1").catch(() => null);
    await waitFor(() => raw(handle).inFlightWakes.has("sb-1"));
    const destroy = handle.hub!.destroyHubSandbox("sb-1", "test", { pull: false });
    await Bun.sleep(30);
    expect(boat.sandboxes.has("sb-1")).toBe(true);
    releaseResume();
    boat.resumeGate = null;
    await wake;
    await destroy;
    expect(boat.sandboxes.has("sb-1")).toBe(false);
    expect(handle.state.getHubSandbox("sb-1")).toBeUndefined();
    // No wake starts on a VM being destroyed
    await expect(handle.hub!.wakeHubSandbox("sb-1")).rejects.toThrow();
  });

  test("the reaper leaves a record woken after its list, and drops the bridge of one it marks asleep", async () => {
    const { boat, handle } = await setupHub();
    const sb = boat.sandboxes.get("sb-1")!;
    sb.state = "stopped";
    sb.stoppedAt = new Date().toISOString();
    // The list says stopped, but the VM woke right after it was taken
    const realList = boat.list.bind(boat);
    boat.list = async () => {
      const before = (await realList()).map((s) => ({ ...s }));
      handle.state.updateHubSandbox("sb-1", (s) => {
        s.lastActiveAt = new Date(Date.now() + 1_000).toISOString();
      });
      return before;
    };
    await handle.lifecycle.reaperTick();
    expect(handle.state.getHubSandbox("sb-1")!.phase).toBe("running");

    // Really stopped outside the Hub: marked asleep, and no bridge stays routed to it
    boat.list = realList;
    handle.state.updateHubSandbox("sb-1", (s) => {
      s.lastActiveAt = new Date(Date.now() - 60_000).toISOString();
    });
    raw(handle).bridges.set("sb-1", { stop() {} });
    await handle.lifecycle.reaperTick();
    expect(handle.state.getHubSandbox("sb-1")!.phase).toBe("sleeping");
    expect(raw(handle).bridges.has("sb-1")).toBe(false);
  });

  test("an upsize never records a size while an older wake is resuming the VM", async () => {
    const { handle } = await setupHub();
    await handle.hub!.sleepHubSandbox("sb-1");
    raw(handle).inFlightWakes.set("sb-1", new Promise<HubSandboxRecord>(() => {}));
    const res = await handle.hub!.upsizeHubSandbox("sb-1", "xlarge", { trigger: "test" });
    expect(res.ok).toBe(false);
    expect(handle.state.getHubSandbox("sb-1")!.size).toBe("large");
    raw(handle).inFlightWakes.delete("sb-1");
  });

  test("a chat moved to another VM leaves its old record, and destroying the old VM keeps its route", async () => {
    const { vm, cfg, boat, handle } = await setupHub();
    seedHubSandbox(handle, cfg, vm.url, "sb-2");
    boat.sandboxes.set("sb-2", { id: "sb-2", name: "test-sb-2", state: "running", stoppedAt: null });
    seedThread(handle, "sb-1", threadRow("t-move", "vm-proj-my-app", false));
    raw(handle).bindThreadToSandbox("t-move", "sb-2");
    expect(handle.state.getHubSandbox("sb-1")!.threadIds).not.toContain("t-move");
    expect(handle.state.getHubSandbox("sb-2")!.threadIds).toContain("t-move");
    // Even with a stale listing on the old record, its destroy does not unroute the chat
    handle.state.updateHubSandbox("sb-1", (s) => {
      s.threadIds.push("t-move");
    });
    await handle.hub!.destroyHubSandbox("sb-1", "test", { pull: false });
    expect(raw(handle).threadToSandbox.get("t-move")).toBe("sb-2");
  });
});
