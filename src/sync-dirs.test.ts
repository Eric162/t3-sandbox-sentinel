import { afterEach, describe, expect, test } from "bun:test";
import { chmodSync, cpSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import type { SentinelConfig } from "./config.ts";
import { LifecycleManager } from "./lifecycle.ts";
import type { CreateSandboxOptions, ExecResult, ResumeResult, SandboxInfo, SandboxProvider } from "./providers/types.ts";
import { StateStore } from "./state.ts";
import { scanSyncDirs, syncCacheFilePath, type LocalSyncSnapshot } from "./sync-dirs.ts";

const cleanups: Array<() => void> = [];
afterEach(() => {
  while (cleanups.length) cleanups.pop()!();
});

function tempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

function writeMode(path: string, content: string, mode: number): void {
  mkdirSync(dirname(path), { recursive: true });
  writeFileSync(path, content);
  chmodSync(path, mode);
}

function writeCanonicalHome(root: string): string {
  const source = join(root, "canonical-home");
  writeMode(join(source, ".claude", "CLAUDE.md"), "# claude rules\n", 0o640);
  writeMode(join(source, ".claude", "skills", "review", "SKILL.md"), "# review skill\n", 0o755);
  writeMode(join(source, ".codex", "AGENTS.md"), "# codex rules\n", 0o600);
  writeMode(join(source, ".config", "devin", "AGENTS.md"), "# devin rules\n", 0o644);
  writeMode(join(source, ".config", "devin", "config.json"), "{\"alpha\":true}\n", 0o600);
  writeMode(join(source, ".gemini", "GEMINI.md"), "# gemini rules\n", 0o640);
  writeMode(join(source, ".t3", "userdata", "providers", "antigravity", "provider.json"), "{\"installed\":true}\n", 0o600);
  return source;
}

function homeRelative(remotePath: string): string {
  if (!remotePath.startsWith("~/")) throw new Error(`test expects a home-relative remote path, got ${remotePath}`);
  return remotePath.slice(2);
}

function expectSyncedFiles(scan: LocalSyncSnapshot, vmHome: string): void {
  for (const entry of scan.entries.values()) {
    const path = join(vmHome, homeRelative(entry.remotePath));
    expect(readFileSync(path, "utf8")).toBe(readFileSync(entry.localPath, "utf8"));
    expect(statSync(path).mode & 0o777).toBe(parseInt(entry.mode, 8));
  }
}

class SnapshotExcludingProvider implements SandboxProvider {
  readonly name = "snapshot-fake";
  readonly capabilities = new Set(["pause", "snapshots"] as const);
  readonly sandboxes = new Map<string, SandboxInfo>();
  readonly uploads: Array<{ id: string; localPath: string; remotePath: string; bytes: Uint8Array }> = [];
  readonly execScripts: Array<{ id: string; script: string }> = [];
  private nextId = 0;

  constructor(readonly root: string) {
    mkdirSync(join(root, "vms"), { recursive: true });
    mkdirSync(join(root, "snapshots"), { recursive: true });
  }

  home(id: string): string {
    return join(this.root, "vms", id);
  }

  snapshotHome(name: string): string {
    return join(this.root, "snapshots", name);
  }

  stripSnapshotExcluded(home: string): void {
    for (const rel of [".claude", ".codex", ".gemini", join(".config", "devin")]) {
      rmSync(join(home, rel), { recursive: true, force: true });
    }
  }

  stripSandbox(id: string): void {
    this.stripSnapshotExcluded(this.home(id));
  }

  async create(opts: CreateSandboxOptions): Promise<string> {
    const id = `sb-${++this.nextId}`;
    const home = this.home(id);
    if (opts.fromSnapshot) {
      cpSync(this.snapshotHome(opts.fromSnapshot), home, { recursive: true });
    } else {
      mkdirSync(home, { recursive: true });
    }
    this.sandboxes.set(id, { id, name: opts.name, state: "running" });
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
    rmSync(this.home(id), { recursive: true, force: true });
  }

  async exposePort(id: string): Promise<{ url: string }> {
    return { url: `http://127.0.0.1:9/${id}` };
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

  async saveSnapshot(id: string, name: string): Promise<void> {
    const dest = this.snapshotHome(name);
    rmSync(dest, { recursive: true, force: true });
    cpSync(this.home(id), dest, { recursive: true });
    this.stripSnapshotExcluded(dest);
  }

  async listSnapshots(): Promise<string[]> {
    return readdirSync(join(this.root, "snapshots")).sort();
  }

  vmPath(id: string, remote: string): string {
    const home = this.home(id);
    if (remote === "~") return home;
    if (remote.startsWith("~/")) return join(home, remote.slice(2));
    if (remote.startsWith("/")) return join(this.root, "absolute", `.${remote}`);
    return join(home, remote);
  }

  async upload(id: string, localPath: string, remotePath: string): Promise<void> {
    const bytes = new Uint8Array(readFileSync(localPath));
    this.uploads.push({ id, localPath, remotePath, bytes });
    const dest = this.vmPath(id, remotePath);
    mkdirSync(dirname(dest), { recursive: true });
    writeFileSync(dest, bytes, { mode: 0o600 });
  }

  async download(): Promise<void> {
    throw new Error("download is not needed by these tests");
  }

  async exec(id: string, script: string): Promise<ExecResult> {
    this.execScripts.push({ id, script });
    if (script.includes("bash ~/.t3-sentinel/provision-base.sh")) {
      return {
        exitCode: 0,
        stdout: JSON.stringify({
          t3Version: "t3 v0.1.0",
          upstreamToken: "upstream-token",
          descriptor: { environmentId: "env" },
          authSession: {},
        }),
        stderr: "",
      };
    }
    const proc = Bun.spawnSync(["bash", "-c", script], {
      cwd: this.home(id),
      env: { ...process.env, HOME: this.home(id) },
    });
    return { exitCode: proc.exitCode, stdout: proc.stdout.toString(), stderr: proc.stderr.toString() };
  }

  async execOk(id: string, script: string): Promise<string> {
    const res = await this.exec(id, script);
    if (res.exitCode !== 0) throw new Error(res.stderr || `exit ${res.exitCode}`);
    return res.stdout;
  }
}

function makeConfig(stateDir: string, syncFrom: string): SentinelConfig {
  return {
    domain: "boat.example.com",
    controlHost: "ctrl.boat.example.com",
    listenHost: "127.0.0.1",
    listenPort: 0,
    stateDir,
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
      app: { snapshot: "base-t3", workdir: "/home/user/app", registerProject: false },
    },
  };
}

async function bakeFixture(name: string) {
  const dir = tempDir(name);
  const source = writeCanonicalHome(dir);
  const cfg = makeConfig(join(dir, "state"), source);
  const state = new StateStore(cfg.stateDir, cfg);
  const provider = new SnapshotExcludingProvider(join(dir, "provider"));
  const lifecycle = new LifecycleManager(cfg, state, provider);
  await lifecycle.bake("base");
  return { dir, source, cfg, state, provider, lifecycle };
}

function placeScripts(provider: SnapshotExcludingProvider, sandboxId: string): string[] {
  return provider.execScripts.filter((r) => r.id === sandboxId && r.script.includes("t3s_place()")).map((r) => r.script);
}

describe("snapshot-safe syncDirs cache", () => {
  test("bake stores the cache in ~/.t3-sentinel while the snapshot strips agent config homes", async () => {
    const { provider, source } = await bakeFixture("t3-sync-cache-bake-");
    const scan = scanSyncDirs([{ from: source, to: "~" }]);
    const snapshotHome = provider.snapshotHome("base-t3");

    expect(existsSync(join(snapshotHome, ".t3-sentinel", "sync-cache", "materialize.sh"))).toBe(true);
    expect(readFileSync(join(snapshotHome, ".t3-sentinel", "sync-cache", "root-hash"), "utf8").trim()).toBe(scan.manifest.rootHash);
    expect(existsSync(join(snapshotHome, ".claude"))).toBe(false);
    expect(existsSync(join(snapshotHome, ".codex"))).toBe(false);
    expect(existsSync(join(snapshotHome, ".config", "devin"))).toBe(false);
    expect(existsSync(join(snapshotHome, ".gemini"))).toBe(false);
    expect(existsSync(join(snapshotHome, ".t3", "userdata", "providers", "antigravity", "provider.json"))).toBe(true);
  });

  test("spawn restores every stripped file byte- and mode-exactly while uploading no sync delta", async () => {
    const { provider, lifecycle, source } = await bakeFixture("t3-sync-cache-spawn-");
    const scan = scanSyncDirs([{ from: source, to: "~" }]);

    const result = await lifecycle.spawn("app", "boat-1");
    const sandboxId = result.slot.sandboxId!;
    const vmHome = provider.home(sandboxId);

    expectSyncedFiles(scan, vmHome);
    expect(existsSync(join(vmHome, ".claude", "CLAUDE.md"))).toBe(true);
    const placed = placeScripts(provider, sandboxId).join("\n");
    expect(placed).not.toContain(".claude/CLAUDE.md");
    expect(placed).not.toContain("sync-cache/files/");
  });

  test("wake after pause snapshot stripping restores .claude and .config/devin with zero uploaded bytes", async () => {
    const { provider, lifecycle, source } = await bakeFixture("t3-sync-cache-wake-");
    const scan = scanSyncDirs([{ from: source, to: "~" }]);
    const result = await lifecycle.spawn("app", "boat-1");
    const sandboxId = result.slot.sandboxId!;
    const vmHome = provider.home(sandboxId);

    await lifecycle.sleep("boat-1");
    provider.stripSandbox(sandboxId);
    expect(existsSync(join(vmHome, ".claude"))).toBe(false);
    expect(existsSync(join(vmHome, ".config", "devin"))).toBe(false);

    const uploadsBefore = provider.uploads.length;
    const awake = await lifecycle.wake("boat-1");
    expect(awake.phase).toBe("running");
    expect(provider.uploads).toHaveLength(uploadsBefore);
    expectSyncedFiles(scan, vmHome);
  });

  test("sync deltas update final files, cache bytes, materialize.sh, root-hash, and wake restoration", async () => {
    const { provider, lifecycle, source } = await bakeFixture("t3-sync-cache-delta-");
    const result = await lifecycle.spawn("app", "boat-1");
    const sandboxId = result.slot.sandboxId!;
    const vmHome = provider.home(sandboxId);

    writeMode(join(source, ".claude", "CLAUDE.md"), "# claude rules v2\n", 0o640);
    writeMode(join(source, ".codex", "NEW.md"), "# new codex file\n", 0o600);
    rmSync(join(source, ".gemini", "GEMINI.md"));

    const sync = await lifecycle.syncAgentFilesToSandbox(sandboxId);
    expect(sync?.unchanged).toBe(false);
    expect(sync?.changed).toBe(2);
    expect(sync?.removed).toBe(1);

    const scan = scanSyncDirs([{ from: source, to: "~" }]);
    expectSyncedFiles(scan, vmHome);
    expect(existsSync(join(vmHome, ".gemini", "GEMINI.md"))).toBe(false);
    const cacheFile = (remote: string) => join(vmHome, homeRelative(syncCacheFilePath(remote)));
    expect(readFileSync(cacheFile("~/.claude/CLAUDE.md"), "utf8")).toBe("# claude rules v2\n");
    expect(readFileSync(cacheFile("~/.codex/NEW.md"), "utf8")).toBe("# new codex file\n");
    expect(existsSync(cacheFile("~/.gemini/GEMINI.md"))).toBe(false);
    expect(readFileSync(join(vmHome, ".t3-sentinel", "sync-cache", "root-hash"), "utf8").trim()).toBe(scan.manifest.rootHash);
    const materialize = readFileSync(join(vmHome, ".t3-sentinel", "sync-cache", "materialize.sh"), "utf8");
    expect(statSync(join(vmHome, ".t3-sentinel", "sync-cache", "materialize.sh")).mode & 0o777).toBe(0o700);
    expect(materialize).toContain(".codex/NEW.md");
    expect(materialize).not.toContain(".gemini/GEMINI.md");

    await lifecycle.sleep("boat-1");
    provider.stripSandbox(sandboxId);
    const uploadsBefore = provider.uploads.length;
    await lifecycle.wake("boat-1");
    expect(provider.uploads).toHaveLength(uploadsBefore);
    expectSyncedFiles(scan, vmHome);
    expect(existsSync(join(vmHome, ".gemini", "GEMINI.md"))).toBe(false);
  });

  test("a snapshot predating the cache falls back to a full sync cache upload on spawn", async () => {
    const { provider, lifecycle, source } = await bakeFixture("t3-sync-cache-oldsnap-");
    rmSync(join(provider.snapshotHome("base-t3"), ".t3-sentinel", "sync-cache"), { recursive: true, force: true });

    const result = await lifecycle.spawn("app", "boat-1");
    const sandboxId = result.slot.sandboxId!;
    expectSyncedFiles(scanSyncDirs([{ from: source, to: "~" }]), provider.home(sandboxId));
    expect(placeScripts(provider, sandboxId).join("\n")).toContain("sync-cache/files/");
  });

  test("runtime Claude settings are written after materialize and are never clobbered by syncDirs", async () => {
    const dir = tempDir("t3-sync-cache-runtime-");
    const source = writeCanonicalHome(dir);
    writeMode(join(source, ".claude", "settings.json"), "{\"env\":{\"ANTHROPIC_AUTH_TOKEN\":\"sync-canary\"}}\n", 0o600);
    const cfg = makeConfig(join(dir, "state"), source);
    cfg.llmProxy = { host: "llm.example.com", upstreamUrl: "http://127.0.0.1:1", upstreamApiKey: "secret" };
    const state = new StateStore(cfg.stateDir, cfg);
    const provider = new SnapshotExcludingProvider(join(dir, "provider"));
    const lifecycle = new LifecycleManager(cfg, state, provider);
    await lifecycle.bake("base");

    const result = await lifecycle.spawn("app", "boat-1");
    const vmHome = provider.home(result.slot.sandboxId!);
    const settings = JSON.parse(readFileSync(join(vmHome, ".claude", "settings.json"), "utf8")) as {
      env: Record<string, string>;
    };
    expect(settings.env.ANTHROPIC_BASE_URL).toBe("https://llm.example.com");
    expect(settings.env.ANTHROPIC_AUTH_TOKEN).toBe(result.slot.llmToken!);
    expect(settings.env.ANTHROPIC_AUTH_TOKEN).not.toBe("sync-canary");
    const cacheSettings = join(vmHome, homeRelative(syncCacheFilePath("~/.claude/settings.json")));
    expect(readFileSync(cacheSettings, "utf8")).toContain("sync-canary");
  });
});
