import { exec, execFile } from "node:child_process";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { promisify } from "node:util";
import type { AgentConfigSyncConfig } from "./config.ts";
import { scanSyncDirs, type SyncDirConfig } from "./sync-dirs.ts";

const execFileAsync = promisify(execFile);
const execAsync = promisify(exec);

export interface AgentConfigSyncStatus {
  enabled: boolean;
  running: boolean;
  repoDir: string | null;
  remote: string;
  branch: string;
  buildCmd: string;
  checkIntervalMinutes: number;
  lastCheckAt: string | null;
  lastSuccessAt: string | null;
  lastCommit: string | null;
  lastHash: string | null;
  lastError: string | null;
}

type GitRunner = (args: string[], cwd: string, timeoutMs: number) => Promise<string>;
type BuildRunner = (cmd: string, cwd: string, timeoutMs: number) => Promise<void>;

async function defaultGitRunner(args: string[], cwd: string, timeoutMs: number): Promise<string> {
  const { stdout } = await execFileAsync("git", args, {
    cwd,
    timeout: timeoutMs,
    maxBuffer: 1024 * 1024,
  });
  return stdout.trim();
}

async function defaultBuildRunner(cmd: string, cwd: string, timeoutMs: number): Promise<void> {
  await execAsync(cmd, {
    cwd,
    timeout: timeoutMs,
    maxBuffer: 1024 * 1024,
  });
}

/**
 * Host-side keeper for the canonical agent-config checkout. It only fast-forwards a clean checkout,
 * rebuilds `dist/boat/home` when the commit changes (or the output is missing), and never restarts or
 * fails Sentinel when the remote/build is unhealthy: the previous good dist tree stays in place.
 */
export class AgentConfigSync {
  private readonly cfg: AgentConfigSyncConfig | undefined;
  private readonly syncDirs: SyncDirConfig[];
  private readonly gitRunner: GitRunner;
  private readonly buildRunner: BuildRunner;
  private timer: ReturnType<typeof setInterval> | null = null;
  private inFlight: Promise<{ ok: boolean; action: string; error?: string }> | null = null;
  private status: Omit<AgentConfigSyncStatus, "enabled" | "running" | "repoDir" | "remote" | "branch" | "buildCmd" | "checkIntervalMinutes"> = {
    lastCheckAt: null,
    lastSuccessAt: null,
    lastCommit: null,
    lastHash: null,
    lastError: null,
  };
  /** Bounded operations; exposed for focused tests. */
  gitTimeoutMs = 30_000;
  buildTimeoutMs = 180_000;

  constructor(
    config: AgentConfigSyncConfig | undefined,
    opts: {
      syncDirs?: SyncDirConfig[];
      gitRunner?: GitRunner;
      buildRunner?: BuildRunner;
    } = {},
  ) {
    this.cfg = config;
    this.syncDirs = opts.syncDirs ?? [];
    this.gitRunner = opts.gitRunner ?? defaultGitRunner;
    this.buildRunner = opts.buildRunner ?? defaultBuildRunner;
  }

  get enabled(): boolean {
    return this.cfg?.enabled === true;
  }

  get repoDir(): string | null {
    return this.cfg?.repoDir ?? null;
  }

  get remote(): string {
    return this.cfg?.remote ?? "origin";
  }

  get branch(): string {
    return this.cfg?.branch ?? "main";
  }

  get buildCmd(): string {
    return this.cfg?.buildCmd ?? "bun run build";
  }

  get checkIntervalMinutes(): number {
    return this.cfg?.checkIntervalMinutes ?? 5;
  }

  start(): boolean {
    if (!this.enabled) return false;
    if (!this.repoDir) throw new Error(`agentConfig.repoDir is required when agentConfig.enabled is true`);
    if (this.timer) return true;
    void this.check();
    this.timer = setInterval(() => {
      void this.check();
    }, this.checkIntervalMinutes * 60_000);
    this.timer.unref();
    return true;
  }

  stop(): void {
    if (this.timer) clearInterval(this.timer);
    this.timer = null;
  }

  getStatus(): AgentConfigSyncStatus {
    return {
      enabled: this.enabled,
      running: this.timer !== null,
      repoDir: this.repoDir,
      remote: this.remote,
      branch: this.branch,
      buildCmd: this.buildCmd,
      checkIntervalMinutes: this.checkIntervalMinutes,
      ...this.status,
    };
  }

  async check(): Promise<{ ok: boolean; action: string; error?: string }> {
    if (!this.enabled || !this.repoDir) {
      return { ok: false, action: "disabled", error: "agent-config sync is disabled" };
    }
    if (this.inFlight) return this.inFlight;
    this.inFlight = this.doCheck().finally(() => {
      this.inFlight = null;
    });
    return this.inFlight;
  }

  private async doCheck(): Promise<{ ok: boolean; action: string; error?: string }> {
    const repoDir = this.repoDir!;
    this.status.lastCheckAt = new Date().toISOString();
    try {
      await this.git(["fetch", this.remote], repoDir, this.gitTimeoutMs);

      const dirty = await this.git(["status", "--porcelain"], repoDir, this.gitTimeoutMs);
      if (dirty) throw new Error("checkout is dirty; keeping the last good dist/boat/home");

      const currentBranch = await this.git(["branch", "--show-current"], repoDir, this.gitTimeoutMs);
      if (currentBranch !== this.branch) {
        throw new Error(`checkout is on branch "${currentBranch || "(detached)"}", expected "${this.branch}"`);
      }

      const remoteRef = `${this.remote}/${this.branch}`;
      const counts = await this.git(["rev-list", "--left-right", "--count", `HEAD...${remoteRef}`], repoDir, this.gitTimeoutMs);
      const [aheadRaw, behindRaw] = counts.split(/\s+/);
      const ahead = Number(aheadRaw);
      const behind = Number(behindRaw);
      if (!Number.isFinite(ahead) || !Number.isFinite(behind)) {
        throw new Error(`could not compare HEAD with ${remoteRef}`);
      }
      if (ahead > 0) {
        throw new Error(`checkout has ${ahead} local commit(s) not in ${remoteRef}; refusing non-fast-forward sync`);
      }

      const distDir = join(repoDir, "dist", "boat", "home");
      const distMissing = !existsSync(distDir);
      let action = "unchanged";
      if (behind > 0) {
        await this.git(["pull", "--ff-only", this.remote, this.branch], repoDir, this.gitTimeoutMs);
        action = "updated";
      }

      if (behind > 0 || distMissing) {
        await this.buildRunner(this.buildCmd, repoDir, this.buildTimeoutMs);
        if (!existsSync(distDir)) {
          throw new Error(`build completed but dist/boat/home is still missing`);
        }
        action = behind > 0 ? "updated" : "built";
      }

      this.status.lastCommit = await this.git(["rev-parse", "HEAD"], repoDir, this.gitTimeoutMs);
      if (this.syncDirs.length > 0) {
        this.status.lastHash = scanSyncDirs(this.syncDirs).manifest.rootHash;
      }
      this.status.lastSuccessAt = new Date().toISOString();
      this.status.lastError = null;
      return { ok: true, action };
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      this.status.lastError = msg;
      console.warn(`[agent-config] sync failed; keeping last good dist/boat/home: ${msg}`);
      return { ok: false, action: "error", error: msg };
    }
  }

  private async git(args: string[], cwd: string, timeoutMs: number): Promise<string> {
    try {
      return await this.gitRunner(args, cwd, timeoutMs);
    } catch (err) {
      if (err instanceof Error) throw err;
      throw new Error(String(err));
    }
  }
}
