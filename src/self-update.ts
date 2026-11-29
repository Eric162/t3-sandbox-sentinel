import { dirname, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import type { SelfUpdateConfig } from "./config.ts";

export interface SelfUpdateStatus {
  enabled: boolean;
  autoApply: boolean;
  repoDir: string;
  remote: string;
  branch: string;
  eligible: boolean;
  ineligibleReason: string | null;
  currentCommit: string | null;
  latestCommit: string | null;
  commitsBehind: number;
  updateAvailable: boolean;
  updating: boolean;
  pendingRestart: boolean;
  lastCheckedAt: string | null;
  lastUpdatedAt: string | null;
  lastError: string | null;
}

export interface SelfUpdateApplyResult {
  ok: boolean;
  updated: boolean;
  deferred?: boolean;
  reason?: string;
  fromCommit?: string | null;
  toCommit?: string | null;
  restarting?: boolean;
}

export type CmdRunner = (
  cmd: string[],
  opts: { cwd: string; timeoutMs: number },
) => Promise<{ exitCode: number; stdout: string; stderr: string }>;

const defaultRunCmd: CmdRunner = async (cmd, opts) => {
  const proc = Bun.spawn(cmd, {
    cwd: opts.cwd,
    stdout: "pipe",
    stderr: "pipe",
  });
  const timer = setTimeout(() => {
    try {
      proc.kill();
    } catch {
      // ignore
    }
  }, opts.timeoutMs);
  try {
    const [stdout, stderr, exitCode] = await Promise.all([
      new Response(proc.stdout).text(),
      new Response(proc.stderr).text(),
      proc.exited,
    ]);
    return { exitCode, stdout, stderr };
  } finally {
    clearTimeout(timer);
  }
};

const DEFAULT_REPO_DIR = resolve(dirname(fileURLToPath(import.meta.url)), "..");

/**
 * Automatic Sentinel self-updater.
 *
 * Periodically checks `<remote>/<branch>` (default `origin/main`). When running from a clean git
 * checkout on that exact branch and fast-forward commits exist:
 * - pulls with `git pull --ff-only`,
 * - runs `bun install --frozen-lockfile` if `package.json` or `bun.lock` changed,
 * - and triggers a clean graceful restart once no bakes or VM spawns are in flight (systemd
 *   `Restart=always` / Docker `restart: unless-stopped` brings the new version back in ~1-3s).
 */
export class SelfUpdater {
  private readonly enabled: boolean;
  private readonly autoApply: boolean;
  private readonly repoDir: string;
  private readonly remote: string;
  private readonly branch: string;
  private readonly checkIntervalMs: number;
  private readonly runCmd: CmdRunner;
  private readonly isBusy: () => string | null;
  private readonly onRestart: () => void;
  private readonly restartDelayMs: number;

  private eligible = false;
  private ineligibleReason: string | null = "not checked yet";
  private currentCommit: string | null = null;
  private latestCommit: string | null = null;
  private commitsBehind = 0;
  private updateAvailable = false;
  private updating = false;
  private pendingRestart = false;
  private lastCheckedAt: string | null = null;
  private lastUpdatedAt: string | null = null;
  private lastError: string | null = null;

  private timer: ReturnType<typeof setInterval> | null = null;
  private initialTimer: ReturnType<typeof setTimeout> | null = null;
  private inFlight: Promise<SelfUpdateStatus> | null = null;

  constructor(
    cfg: SelfUpdateConfig | undefined,
    opts: {
      repoDir?: string;
      runCmd?: CmdRunner;
      isBusy?: () => string | null;
      onRestart?: () => void;
      restartDelayMs?: number;
    } = {},
  ) {
    this.enabled = cfg?.enabled !== false;
    this.autoApply = cfg?.autoApply !== false;
    this.repoDir = opts.repoDir ?? DEFAULT_REPO_DIR;
    this.remote = cfg?.remote?.trim() || "origin";
    this.branch = cfg?.branch?.trim() || "main";
    const mins = Math.max(5, Number(cfg?.checkIntervalMinutes ?? 60));
    this.checkIntervalMs = mins * 60_000;
    this.runCmd = opts.runCmd ?? defaultRunCmd;
    this.isBusy = opts.isBusy ?? (() => null);
    this.onRestart = opts.onRestart ?? (() => process.exit(0));
    this.restartDelayMs = opts.restartDelayMs ?? 500;
  }

  getStatus(): SelfUpdateStatus {
    return {
      enabled: this.enabled,
      autoApply: this.autoApply,
      repoDir: this.repoDir,
      remote: this.remote,
      branch: this.branch,
      eligible: this.eligible,
      ineligibleReason: this.ineligibleReason,
      currentCommit: this.currentCommit,
      latestCommit: this.latestCommit,
      commitsBehind: this.commitsBehind,
      updateAvailable: this.updateAvailable,
      updating: this.updating,
      pendingRestart: this.pendingRestart,
      lastCheckedAt: this.lastCheckedAt,
      lastUpdatedAt: this.lastUpdatedAt,
      lastError: this.lastError,
    };
  }

  start(): void {
    if (!this.enabled || this.timer) return;
    const tick = () => {
      void this.tick().catch((err) => {
        console.warn("[self-update] check failed:", err instanceof Error ? err.message : err);
      });
    };
    this.initialTimer = setTimeout(tick, 60_000);
    (this.initialTimer as { unref?: () => void }).unref?.();
    this.timer = setInterval(tick, this.checkIntervalMs);
    (this.timer as { unref?: () => void }).unref?.();
  }

  stop(): void {
    if (this.initialTimer) {
      clearTimeout(this.initialTimer);
      this.initialTimer = null;
    }
    if (this.timer) {
      clearInterval(this.timer);
      this.timer = null;
    }
  }

  async tick(): Promise<SelfUpdateStatus> {
    const status = await this.check();
    if (this.autoApply && status.eligible && status.updateAvailable) {
      await this.apply();
    }
    return this.getStatus();
  }

  async check(): Promise<SelfUpdateStatus> {
    if (this.inFlight) return this.inFlight;
    this.inFlight = this.doCheck().finally(() => {
      this.inFlight = null;
    });
    return this.inFlight;
  }

  private async doCheck(): Promise<SelfUpdateStatus> {
    this.lastCheckedAt = new Date().toISOString();
    this.lastError = null;
    try {
      const inside = await this.runCmd(["git", "rev-parse", "--is-inside-work-tree"], {
        cwd: this.repoDir,
        timeoutMs: 10_000,
      });
      if (inside.exitCode !== 0 || inside.stdout.trim() !== "true") {
        this.eligible = false;
        this.ineligibleReason = "not a git checkout";
        this.updateAvailable = false;
        return this.getStatus();
      }

      const [headRefRes, headShaRes, dirtyRes] = await Promise.all([
        this.runCmd(["git", "rev-parse", "--abbrev-ref", "HEAD"], { cwd: this.repoDir, timeoutMs: 10_000 }),
        this.runCmd(["git", "rev-parse", "--short", "HEAD"], { cwd: this.repoDir, timeoutMs: 10_000 }),
        // Untracked files (config backups, local assets) can't be lost by `pull --ff-only`, which refuses to overwrite them
        this.runCmd(["git", "status", "--porcelain", "--untracked-files=no"], { cwd: this.repoDir, timeoutMs: 10_000 }),
      ]);

      this.currentCommit = headShaRes.exitCode === 0 ? headShaRes.stdout.trim() : null;
      const headRef = headRefRes.stdout.trim();
      if (headRef !== this.branch) {
        this.eligible = false;
        this.ineligibleReason = `checked out on "${headRef}" (auto-update tracks "${this.branch}")`;
        this.updateAvailable = false;
        return this.getStatus();
      }
      if (dirtyRes.stdout.trim().length > 0) {
        this.eligible = false;
        this.ineligibleReason = "working tree has local uncommitted changes";
        this.updateAvailable = false;
        return this.getStatus();
      }

      this.eligible = true;
      this.ineligibleReason = null;

      const fetchRes = await this.runCmd(["git", "fetch", "--quiet", this.remote, this.branch], {
        cwd: this.repoDir,
        timeoutMs: 30_000,
      });
      if (fetchRes.exitCode !== 0) {
        this.lastError = `git fetch failed: ${fetchRes.stderr.trim() || `exit ${fetchRes.exitCode}`}`;
        return this.getStatus();
      }

      const refTarget = `${this.remote}/${this.branch}`;
      const [latestShaRes, behindRes, ancestorRes] = await Promise.all([
        this.runCmd(["git", "rev-parse", "--short", refTarget], { cwd: this.repoDir, timeoutMs: 10_000 }),
        this.runCmd(["git", "rev-list", "--count", `HEAD..${refTarget}`], { cwd: this.repoDir, timeoutMs: 10_000 }),
        this.runCmd(["git", "merge-base", "--is-ancestor", "HEAD", refTarget], { cwd: this.repoDir, timeoutMs: 10_000 }),
      ]);

      this.latestCommit = latestShaRes.exitCode === 0 ? latestShaRes.stdout.trim() : null;
      this.commitsBehind = behindRes.exitCode === 0 ? Math.max(0, Number.parseInt(behindRes.stdout.trim(), 10) || 0) : 0;
      if (this.commitsBehind > 0 && ancestorRes.exitCode !== 0) {
        this.eligible = false;
        this.ineligibleReason = `local ${this.branch} has diverged from ${refTarget}`;
        this.updateAvailable = false;
        return this.getStatus();
      }
      this.updateAvailable = this.commitsBehind > 0;
      return this.getStatus();
    } catch (err) {
      this.lastError = err instanceof Error ? err.message : String(err);
      return this.getStatus();
    }
  }

  async apply(opts: { force?: boolean } = {}): Promise<SelfUpdateApplyResult> {
    if (this.updating) {
      return { ok: false, updated: false, reason: "update already in progress" };
    }
    const status = await this.check();
    if (!status.eligible) {
      return { ok: false, updated: false, reason: status.ineligibleReason ?? "not eligible for self-update" };
    }
    if (!status.updateAvailable) {
      return { ok: true, updated: false, fromCommit: status.currentCommit, toCommit: status.latestCommit };
    }
    if (!opts.force) {
      const busyReason = this.isBusy();
      if (busyReason) {
        this.pendingRestart = true;
        console.log(
          `[self-update] update ${status.currentCommit} -> ${status.latestCommit} available (${status.commitsBehind} commit(s)), deferring while ${busyReason}`,
        );
        return {
          ok: true,
          updated: false,
          deferred: true,
          reason: `deferred while ${busyReason}`,
          fromCommit: status.currentCommit,
          toCommit: status.latestCommit,
        };
      }
    }

    this.updating = true;
    this.lastError = null;
    const fromCommit = status.currentCommit;
    const refTarget = `${this.remote}/${this.branch}`;
    try {
      const changedFilesRes = await this.runCmd(["git", "diff", "--name-only", `HEAD..${refTarget}`], {
        cwd: this.repoDir,
        timeoutMs: 10_000,
      });
      const changedFiles = changedFilesRes.stdout
        .split(/\r?\n/)
        .map((l) => l.trim())
        .filter(Boolean);
      const needsInstall = changedFiles.some((f) => f === "package.json" || f === "bun.lock" || f === "bun.lockb");

      const pullRes = await this.runCmd(["git", "pull", "--ff-only", this.remote, this.branch], {
        cwd: this.repoDir,
        timeoutMs: 60_000,
      });
      if (pullRes.exitCode !== 0) {
        const msg = `git pull --ff-only failed: ${pullRes.stderr.trim() || `exit ${pullRes.exitCode}`}`;
        this.lastError = msg;
        return { ok: false, updated: false, reason: msg };
      }

      if (needsInstall) {
        const bunBin = process.execPath || "bun";
        const installRes = await this.runCmd([bunBin, "install", "--frozen-lockfile"], {
          cwd: this.repoDir,
          timeoutMs: 120_000,
        });
        if (installRes.exitCode !== 0) {
          const msg = `bun install failed: ${installRes.stderr.trim() || `exit ${installRes.exitCode}`}`;
          this.lastError = msg;
          return { ok: false, updated: false, reason: msg };
        }
      }

      const newShaRes = await this.runCmd(["git", "rev-parse", "--short", "HEAD"], {
        cwd: this.repoDir,
        timeoutMs: 10_000,
      });
      const toCommit = newShaRes.exitCode === 0 ? newShaRes.stdout.trim() : status.latestCommit;
      this.currentCommit = toCommit;
      this.latestCommit = toCommit;
      this.commitsBehind = 0;
      this.updateAvailable = false;
      this.pendingRestart = true;
      this.lastUpdatedAt = new Date().toISOString();
      console.log(
        `[self-update] updated Sentinel ${fromCommit ?? "?"} -> ${toCommit ?? "?"}${needsInstall ? " (+ dependencies installed)" : ""}; restarting cleanly...`,
      );
      setTimeout(() => {
        this.onRestart();
      }, this.restartDelayMs).unref?.();
      return { ok: true, updated: true, fromCommit, toCommit, restarting: true };
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      this.lastError = msg;
      return { ok: false, updated: false, reason: msg };
    } finally {
      this.updating = false;
    }
  }
}
