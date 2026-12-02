import { afterEach, describe, expect, test } from "bun:test";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { AgentConfigSync } from "./agent-config-sync.ts";
import { loadConfig, type SentinelConfig } from "./config.ts";
import { createSentinelServer } from "./index.ts";
import { LifecycleManager } from "./lifecycle.ts";
import type { ExecResult, ResumeResult, SandboxInfo, SandboxProvider } from "./providers/types.ts";
import { StateStore } from "./state.ts";
import { scanSyncDirs } from "./sync-dirs.ts";

const cleanups: Array<() => void> = [];
afterEach(() => {
  while (cleanups.length) cleanups.pop()!();
});

function tempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

function writeConfig(dir: string, extra: string): string {
  const path = join(dir, "sentinel.yaml");
  writeFileSync(
    path,
    `domain: example.com
controlSecret: test-secret
stateDir: ${join(dir, "state")}
slots:
  - name: boat-1
projects: {}
${extra}`,
  );
  return path;
}

describe("agentConfig config parsing", () => {
  test("parses the canonical repo sync block with defaults and resolves repoDir", () => {
    const dir = tempDir("t3-agent-config-cfg-");
    const repoDir = join(dir, "agent-config");
    const cfg = loadConfig(
      writeConfig(
        dir,
        `agentConfig:
  enabled: true
  repoDir: ${repoDir}
  checkIntervalMinutes: 1
`,
      ),
    );

    expect(cfg.agentConfig).toEqual({
      enabled: true,
      repoDir,
      checkIntervalMinutes: 5,
    });
  });

  test("requires repoDir when enabled and allows an omitted/disabled block", () => {
    const dir = tempDir("t3-agent-config-cfg-");
    expect(() => loadConfig(writeConfig(dir, `agentConfig:\n  enabled: true\n`))).toThrow(
      "agentConfig.repoDir",
    );

    const dir2 = tempDir("t3-agent-config-cfg-");
    const cfg = loadConfig(writeConfig(dir2, `agentConfig:\n  enabled: false\n`));
    expect(cfg.agentConfig?.enabled).toBe(false);
    expect(cfg.agentConfig?.repoDir).toBeUndefined();
  });
});

describe("AgentConfigSync host loop", () => {
  function makeSync(repoDir: string, state: { dirty?: string; branch?: string; ahead?: number; behind?: number }) {
    const gitCalls: string[] = [];
    const buildCalls: string[] = [];
    const sync = new AgentConfigSync(
      { enabled: true, repoDir, checkIntervalMinutes: 5 },
      {
        syncDirs: [{ from: join(repoDir, "dist", "boat", "home"), to: "~" }],
        gitRunner: async (args) => {
          gitCalls.push(args.join(" "));
          if (args[0] === "status") return state.dirty ?? "";
          if (args[0] === "branch") return state.branch ?? "main";
          if (args[0] === "rev-list") return `${state.ahead ?? 0}\t${state.behind ?? 0}`;
          if (args[0] === "rev-parse") return "abc123abc123";
          if (args[0] === "pull") {
            state.behind = 0;
            return "";
          }
          return "";
        },
        buildRunner: async (cmd) => {
          buildCalls.push(cmd);
          mkdirSync(join(repoDir, "dist", "boat", "home"), { recursive: true });
        },
      },
    );
    return { sync, gitCalls, buildCalls };
  }

  test("fast-forwards a clean expected branch, rebuilds, and records commit plus sync hash", async () => {
    const dir = tempDir("t3-agent-config-loop-");
    const home = join(dir, "dist", "boat", "home", ".claude", "skills", "klav");
    mkdirSync(home, { recursive: true });
    writeFileSync(join(home, "SKILL.md"), "# klav");

    const state = { behind: 1 };
    const { sync, gitCalls, buildCalls } = makeSync(dir, state);
    const result = await sync.check();

    expect(result).toEqual({ ok: true, action: "updated" });
    expect(buildCalls).toEqual(["bun run build"]);
    expect(gitCalls).toEqual([
      "fetch origin",
      "status --porcelain",
      "branch --show-current",
      "rev-list --left-right --count HEAD...origin/main",
      "pull --ff-only origin main",
      "rev-parse HEAD",
    ]);
    const status = sync.getStatus();
    expect(status.lastCommit).toBe("abc123abc123");
    expect(status.lastHash).toBe(scanSyncDirs([{ from: join(dir, "dist", "boat", "home"), to: "~" }]).manifest.rootHash);
    expect(status.lastError).toBeNull();
  });

  test("is a fast no-op when the remote did not move and dist/boat/home exists", async () => {
    const dir = tempDir("t3-agent-config-loop-");
    mkdirSync(join(dir, "dist", "boat", "home"), { recursive: true });
    const { sync, gitCalls, buildCalls } = makeSync(dir, { behind: 0 });

    await expect(sync.check()).resolves.toEqual({ ok: true, action: "unchanged" });
    expect(buildCalls).toEqual([]);
    expect(gitCalls.some((call) => call.startsWith("pull "))).toBe(false);
  });

  test("rebuilds without pulling when only dist/boat/home is missing", async () => {
    const dir = tempDir("t3-agent-config-loop-");
    const { sync, gitCalls, buildCalls } = makeSync(dir, { behind: 0 });

    await expect(sync.check()).resolves.toEqual({ ok: true, action: "built" });
    mkdirSync(join(dir, "dist", "boat", "home"), { recursive: true });
    expect(buildCalls).toEqual(["bun run build"]);
    expect(gitCalls.some((call) => call.startsWith("pull "))).toBe(false);
  });

  test("uses real git fetch and fast-forward pull semantics against a local remote", async () => {
    const dir = tempDir("t3-agent-config-git-");
    const git = (cwd: string, args: string[]): string => {
      const proc = Bun.spawnSync(["git", ...args], { cwd, stdout: "pipe", stderr: "pipe" });
      if (proc.exitCode !== 0) throw new Error(`git ${args.join(" ")}: ${proc.stderr.toString()}`);
      return proc.stdout.toString().trim();
    };
    const bare = join(dir, "remote.git");
    const seed = join(dir, "seed");
    const repoDir = join(dir, "repo");
    mkdirSync(bare, { recursive: true });
    mkdirSync(seed, { recursive: true });
    git(dir, ["init", "--bare", bare]);
    git(dir, ["clone", bare, seed]);
    writeFileSync(join(seed, ".gitignore"), "dist/\n");
    writeFileSync(join(seed, "package.json"), "{}\n");
    git(seed, ["checkout", "-b", "main"]);
    git(seed, ["add", "."]);
    git(seed, ["-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "initial"]);
    git(seed, ["push", "-u", "origin", "main"]);
    git(dir, ["clone", "--branch", "main", bare, repoDir]);

    writeFileSync(join(seed, "rules.md"), "v2\n");
    git(seed, ["add", "rules.md"]);
    git(seed, ["-c", "user.name=Test", "-c", "user.email=test@example.com", "commit", "-m", "update rules"]);
    git(seed, ["push", "origin", "main"]);
    const remoteHead = git(seed, ["rev-parse", "HEAD"]);

    const sync = new AgentConfigSync(
      { enabled: true, repoDir },
      {
        buildRunner: async () => {
          mkdirSync(join(repoDir, "dist", "boat", "home"), { recursive: true });
          writeFileSync(join(repoDir, "dist", "boat", "home", "CLAUDE.md"), "# rules v2");
        },
      },
    );
    const result = await sync.check();

    expect(result).toEqual({ ok: true, action: "updated" });
    expect(git(repoDir, ["rev-parse", "HEAD"])).toBe(remoteHead);
    expect(sync.getStatus().lastCommit).toBe(remoteHead);
    expect(git(repoDir, ["status", "--porcelain"])).toBe("");
  });

  test("keeps the last good dist and status when the checkout is dirty or non-fast-forward", async () => {
    const dir = tempDir("t3-agent-config-loop-");
    mkdirSync(join(dir, "dist", "boat", "home"), { recursive: true });
    const state: { behind: number; dirty?: string; ahead?: number } = { behind: 0 };
    const { sync, buildCalls } = makeSync(dir, state);
    await sync.check();
    const goodHash = sync.getStatus().lastHash;

    state.dirty = " M dist/boat/home/file";
    const dirty = await sync.check();
    expect(dirty.ok).toBe(false);
    expect(dirty.error).toContain("checkout is dirty");
    expect(sync.getStatus().lastHash).toBe(goodHash);
    expect(existsSync(join(dir, "dist", "boat", "home"))).toBe(true);

    state.dirty = "";
    state.ahead = 1;
    state.behind = 1;
    const nonFf = await sync.check();
    expect(nonFf.ok).toBe(false);
    expect(nonFf.error).toContain("refusing non-fast-forward");
    expect(buildCalls).toEqual([]);
    expect(sync.getStatus().lastCommit).toBe("abc123abc123");
  });
});

class FakeProvider implements SandboxProvider {
  readonly name = "fake";
  readonly capabilities = new Set(["pause", "snapshots"] as const);
  readonly sandboxes = new Map<string, SandboxInfo>();
  readonly uploads: Array<{ id: string; localPath: string; remotePath: string; bytes: Uint8Array }> = [];
  readonly execScripts: string[] = [];
  uploadError: Error | null = null;
  endpointUrl = "http://127.0.0.1:9";

  constructor(readonly vmHome: string) {}

  async create(): Promise<string> {
    const id = `sb-${this.sandboxes.size + 1}`;
    this.sandboxes.set(id, { id, state: "running" });
    return id;
  }

  async info(id: string): Promise<SandboxInfo> {
    const sb = this.sandboxes.get(id);
    if (!sb) throw new Error(`unknown sandbox ${id}`);
    return sb;
  }

  async list(): Promise<SandboxInfo[]> {
    return [...this.sandboxes.values()];
  }

  async delete(id: string): Promise<void> {
    this.sandboxes.delete(id);
  }

  async exposePort(id: string): Promise<{ url: string }> {
    return { url: `${this.endpointUrl}/${id}` };
  }

  async pause(id: string): Promise<void> {
    const sb = this.sandboxes.get(id);
    if (sb) sb.state = "stopped";
  }

  async resume(id: string): Promise<ResumeResult> {
    const sb = this.sandboxes.get(id);
    if (!sb) return "data_expired";
    sb.state = "running";
    return "resumed";
  }

  async listSnapshots(): Promise<string[]> {
    return ["base-t3", "env-app"];
  }

  async saveSnapshot(): Promise<void> {}

  vmPath(remote: string): string {
    if (remote.startsWith("~/")) return join(this.vmHome, remote.slice(2));
    if (remote.startsWith("/")) return remote;
    return join(this.vmHome, remote);
  }

  async upload(id: string, localPath: string, remotePath: string): Promise<void> {
    const bytes = new Uint8Array(readFileSync(localPath));
    this.uploads.push({ id, localPath, remotePath, bytes });
    if (this.uploadError) throw this.uploadError;
    const dest = this.vmPath(remotePath);
    mkdirSync(dirname(dest), { recursive: true });
    writeFileSync(dest, bytes, { mode: 0o600 });
  }

  async download(): Promise<void> {
    throw new Error("no such file");
  }

  async exec(_id: string, script: string): Promise<ExecResult> {
    this.execScripts.push(script);
    if (script.includes("t3s_place()")) {
      const proc = Bun.spawnSync(["bash", "-c", script], { env: { ...process.env, HOME: this.vmHome } });
      return { exitCode: proc.exitCode, stdout: proc.stdout.toString(), stderr: proc.stderr.toString() };
    }
    if (script.includes("bash ~/.t3-sentinel/provision-base.sh")) {
      return {
        exitCode: 0,
        stdout: JSON.stringify({ upstreamToken: "upstream-token", descriptor: { environmentId: "env" }, authSession: {} }),
        stderr: "",
      };
    }
    return { exitCode: 0, stdout: "", stderr: "" };
  }

  async execOk(id: string, script: string): Promise<string> {
    const res = await this.exec(id, script);
    if (res.exitCode !== 0) throw new Error(res.stderr || `exit ${res.exitCode}`);
    return res.stdout;
  }
}

function makeLifecycleConfig(dir: string, syncFrom: string): SentinelConfig {
  return {
    domain: "boat.example.com",
    controlHost: "ctrl.boat.example.com",
    listenHost: "127.0.0.1",
    listenPort: 0,
    stateDir: dir,
    controlSecret: "ctrl-secret",
    t3: { version: "0.1.0", channel: "stable", autoUpdateOnWake: false },
    boat: {
      defaultSize: "default",
      baseSnapshot: "base-t3",
      sleepAfterSecs: 600,
      archiveGraceSecs: 20,
      deleteWhen: "archived",
      archiveAction: "delete",
      settleAction: "park",
      reaperIntervalSecs: 300,
      maxSleepingHours: 0,
      sandboxPrefix: "t3s-",
      injectFiles: [],
      syncDirs: [{ from: syncFrom, to: "~" }],
    },
    wakePolicy: "manual",
    slots: [{ name: "boat-1", label: "Boat 1" }],
    projects: {
      app: { snapshot: "env-app", workdir: "/home/user/app" },
    },
  };
}

describe("per-sandbox syncManifest and lightweight wake sync", () => {
  test("records syncManifest on a fresh slot spawn after placing the syncDirs delta", async () => {
    const dir = tempDir("t3-agent-sync-state-");
    const source = join(dir, "home");
    mkdirSync(join(source, ".claude", "skills", "klav"), { recursive: true });
    writeFileSync(join(source, ".claude", "skills", "klav", "SKILL.md"), "# klav v1");
    const cfg = makeLifecycleConfig(join(dir, "state"), source);
    const state = new StateStore(cfg.stateDir, cfg);
    const vmHome = tempDir("t3-agent-sync-vm-");
    const provider = new FakeProvider(vmHome);
    const lifecycle = new LifecycleManager(cfg, state, provider);

    const result = await lifecycle.spawn("app", "boat-1");
    const expected = scanSyncDirs([{ from: source, to: "~" }]).manifest;

    expect(result.slot.phase).toBe("running");
    expect(state.getSlot("boat-1")?.syncManifest).toEqual(expected);
    expect(readFileSync(join(vmHome, ".claude", "skills", "klav", "SKILL.md"), "utf8")).toBe("# klav v1");
  });

  test("wake uploads only the sandbox delta, removes deleted files, persists its manifest, then no-ops", async () => {
    const dir = tempDir("t3-agent-sync-state-");
    const source = join(dir, "home");
    mkdirSync(join(source, ".claude", "skills", "klav"), { recursive: true });
    writeFileSync(join(source, ".claude", "skills", "klav", "SKILL.md"), "# klav v2");

    const oldSource = join(dir, "old-home");
    mkdirSync(join(oldSource, ".claude", "skills", "klav"), { recursive: true });
    mkdirSync(join(oldSource, ".claude", "skills", "old"), { recursive: true });
    writeFileSync(join(oldSource, ".claude", "skills", "klav", "SKILL.md"), "# klav v1");
    writeFileSync(join(oldSource, ".claude", "skills", "old", "SKILL.md"), "# old");
    const oldManifest = scanSyncDirs([{ from: oldSource, to: "~" }]).manifest;

    const vmHome = tempDir("t3-agent-sync-vm-");
    mkdirSync(join(vmHome, ".claude", "skills", "klav"), { recursive: true });
    mkdirSync(join(vmHome, ".claude", "skills", "old"), { recursive: true });
    writeFileSync(join(vmHome, ".claude", "skills", "klav", "SKILL.md"), "# klav v1");
    writeFileSync(join(vmHome, ".claude", "skills", "old", "SKILL.md"), "# old");

    const cfg = makeLifecycleConfig(join(dir, "state"), source);
    const state = new StateStore(cfg.stateDir, cfg);
    state.updateSlot("boat-1", (s) => {
      s.sandboxId = "sb-wake";
      s.watchdogSecret = "wd";
      s.upstreamToken = "upstream";
      s.project = "app";
      s.snapshot = "env-app";
      s.phase = "sleeping";
      s.syncManifest = oldManifest;
    });
    const provider = new FakeProvider(vmHome);
    provider.sandboxes.set("sb-wake", { id: "sb-wake", state: "stopped" });
    const lifecycle = new LifecycleManager(cfg, state, provider);

    const awake = await lifecycle.wake("boat-1");
    const expected = scanSyncDirs([{ from: source, to: "~" }]).manifest;
    expect(awake.phase).toBe("running");
    expect(state.getSlot("boat-1")?.syncManifest).toEqual(expected);
    expect(readFileSync(join(vmHome, ".claude", "skills", "klav", "SKILL.md"), "utf8")).toBe("# klav v2");
    expect(existsSync(join(vmHome, ".claude", "skills", "old", "SKILL.md"))).toBe(false);
    expect(provider.uploads.filter((u) => u.remotePath.includes("bundle-"))).toHaveLength(1);

    const uploadsBefore = provider.uploads.length;
    state.updateSlot("boat-1", (s) => {
      s.phase = "sleeping";
    });
    await provider.pause("sb-wake");
    await lifecycle.wake("boat-1");
    expect(provider.uploads).toHaveLength(uploadsBefore);
  });

  test("the lightweight helper reads and persists a Hub sandbox manifest", async () => {
    const dir = tempDir("t3-agent-sync-state-");
    const source = join(dir, "home");
    mkdirSync(join(source, ".config", "devin"), { recursive: true });
    writeFileSync(join(source, ".config", "devin", "AGENTS.md"), "# devin rules");
    const cfg = makeLifecycleConfig(join(dir, "state"), source);
    const state = new StateStore(cfg.stateDir, cfg);
    state.ensureHub("Boat", ["app"]);
    const now = new Date().toISOString();
    state.setHubSandbox({
      sandboxId: "hub-sb",
      project: "app",
      hubProjectId: "hub-project",
      vmProjectId: "vm-project",
      snapshot: "env-app",
      size: "default",
      upstreamUrl: "http://127.0.0.1:9",
      upstreamToken: "upstream",
      watchdogSecret: "wd",
      llmToken: null,
      klavAgentName: null,
      threadIds: ["thread-1"],
      worktreePaths: [],
      phase: "running",
      createdAt: now,
      lastActiveAt: now,
      lastHeartbeatAt: now,
      sleepingSince: null,
    });
    const vmHome = tempDir("t3-agent-sync-vm-");
    const provider = new FakeProvider(vmHome);
    const lifecycle = new LifecycleManager(cfg, state, provider);

    const first = await lifecycle.syncAgentFilesToSandbox("hub-sb");
    expect(first?.changed).toBe(1);
    expect(state.getHubSandbox("hub-sb")?.syncManifest).toEqual(first?.manifest);
    expect(readFileSync(join(vmHome, ".config", "devin", "AGENTS.md"), "utf8")).toBe("# devin rules");

    const uploadsBefore = provider.uploads.length;
    const second = await lifecycle.syncAgentFilesToSandbox("hub-sb");
    expect(second?.unchanged).toBe(true);
    expect(provider.uploads).toHaveLength(uploadsBefore);
  });

  test("/api/status exposes the host agent-config sync state", async () => {
    const dir = tempDir("t3-agent-sync-state-");
    const source = join(dir, "home");
    mkdirSync(source, { recursive: true });
    const cfg = makeLifecycleConfig(join(dir, "state"), source);
    cfg.agentConfig = { enabled: true, repoDir: join(dir, "agent-config"), checkIntervalMinutes: 5 };
    cfg.security = { dashboardAuth: { enabled: false } };
    const provider = new FakeProvider(tempDir("t3-agent-sync-vm-"));
    const handle = createSentinelServer(cfg, provider, { startBackgroundLoops: false });
    cleanups.push(() => handle.stop());

    const res = await fetch(`http://127.0.0.1:${handle.server.port}/api/status`, {
      headers: { host: cfg.controlHost, authorization: `Bearer ${cfg.controlSecret}` },
    });
    expect(res.status).toBe(200);
    const body = (await res.json()) as {
      agentConfigSync: { enabled: boolean; running: boolean; repoDir: string; checkIntervalMinutes: number; lastError: string | null };
    };
    expect(body.agentConfigSync).toMatchObject({
      enabled: true,
      running: false,
      repoDir: join(dir, "agent-config"),
      checkIntervalMinutes: 5,
      lastError: null,
    });
  });

  test("a failed wake sync is non-fatal and preserves the sandbox's prior manifest", async () => {
    const dir = tempDir("t3-agent-sync-state-");
    const source = join(dir, "home");
    mkdirSync(join(source, ".claude"), { recursive: true });
    writeFileSync(join(source, ".claude", "CLAUDE.md"), "# rules");
    const staleManifest = { rootHash: "stale", files: { "~/.claude/CLAUDE.md": "old-hash" } };

    const cfg = makeLifecycleConfig(join(dir, "state"), source);
    const state = new StateStore(cfg.stateDir, cfg);
    state.updateSlot("boat-1", (s) => {
      s.sandboxId = "sb-wake";
      s.watchdogSecret = "wd";
      s.upstreamToken = "upstream";
      s.project = "app";
      s.snapshot = "env-app";
      s.phase = "sleeping";
      s.syncManifest = staleManifest;
    });
    const vmHome = tempDir("t3-agent-sync-vm-");
    const provider = new FakeProvider(vmHome);
    provider.sandboxes.set("sb-wake", { id: "sb-wake", state: "stopped" });
    provider.uploadError = new Error("upload offline");
    const lifecycle = new LifecycleManager(cfg, state, provider);

    const awake = await lifecycle.wake("boat-1");
    expect(awake.phase).toBe("running");
    expect(state.getSlot("boat-1")?.syncManifest).toEqual(staleManifest);
  });
});
