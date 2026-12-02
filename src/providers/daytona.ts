import { randomBytes } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import type {
  CreateSandboxOptions,
  ExecResult,
  ExposedEndpoint,
  ProviderCapability,
  ResumeResult,
  SandboxInfo,
  SandboxProvider,
} from "./types.ts";

export const DAYTONA_DEFAULT_API_URL = "https://app.daytona.io/api";
export const DAYTONA_DEFAULT_SNAPSHOT = "t3e-base";
export const DAYTONA_DEFAULT_USER = "daytona";
/** Label on every sandbox this provider creates; `list()` returns only these. */
export const DAYTONA_OWNER_LABEL = "managed-by";
export const DAYTONA_OWNER_VALUE = "t3-sentinel";
/** Label carrying the Sentinel name (Daytona names must be unique per org, so they stay the id). */
export const DAYTONA_NAME_LABEL = "t3s-name";
/** Exec calls longer than this run detached and are polled (keeps HTTP requests short). */
export const DAYTONA_MAX_INLINE_EXEC_SECS = 300;
/** Inline commands above this length are staged as a script file first. */
const MAX_INLINE_COMMAND_CHARS = 16_000;

export const DAYTONA_MISSING_KEY_MESSAGE =
  "Daytona provider needs an API key: set provider.apiKey or the DAYTONA_API_KEY environment variable";

export interface DaytonaProviderOptions {
  apiKey: string;
  apiUrl?: string;
  /** Snapshot every chat VM boots from (default `t3e-base`). */
  snapshot?: string;
  /**
   * Sentinel size name -> snapshot name. Daytona fixes CPU/memory/disk on the snapshot and refuses
   * per-sandbox sizes for snapshot-based sandboxes, so a size picks a snapshot built at that size.
   */
  sizeSnapshots?: Record<string, string>;
  /** Daytona region (`us` or `eu`). */
  target?: string;
  /** Distinguishes several Sentinels sharing one Daytona org (added as label `t3s-instance`). */
  instance?: string;
  /** Injected for tests. */
  fetch?: (input: string, init: RequestInit) => Promise<Response>;
  /** Injected for tests. */
  sleep?: (ms: number) => Promise<void>;
  pollIntervalMs?: number;
}

interface DaytonaSandbox {
  id: string;
  state?: string;
  labels?: Record<string, string>;
  updatedAt?: string;
  toolboxProxyUrl?: string;
  errorReason?: string | null;
}

export class DaytonaHttpError extends Error {
  constructor(
    message: string,
    readonly status: number,
  ) {
    super(message);
  }
}

/**
 * Daytona (`daytona.io`) sandboxes over the REST and toolbox APIs with plain `fetch`.
 *
 * - `pause` stops the sandbox; the disk survives `start`, running processes do not. `resume`
 *   relaunches the supervisor loops `provision-base.sh` left on disk (no systemd in Daytona's
 *   containers, so it runs in supervisor mode), then waits for T3 on :3773.
 * - No Sentinel snapshots yet: chat VMs boot from a prebuilt Daytona snapshot and install T3 at boot.
 * - Ports are private: the preview URL needs `x-daytona-preview-token`, sent as an upstream header.
 * - Ownership: only sandboxes labelled `managed-by=t3-sentinel` (and this `instance`, when set) are
 *   listed, so the reaper never touches other sandboxes in a shared org.
 */
export class DaytonaProvider implements SandboxProvider {
  readonly name = "daytona";
  readonly capabilities: ReadonlySet<ProviderCapability> = new Set<ProviderCapability>(["pause", "private-preview"]);
  /** Daytona fixes CPU, memory and disk on the snapshot: a stop/start cannot change them. */
  readonly resizable = false;

  readonly user = DAYTONA_DEFAULT_USER;
  readonly home = `/home/${DAYTONA_DEFAULT_USER}`;
  private readonly apiKey: string;
  private readonly apiUrl: string;
  private readonly snapshot: string;
  private readonly sizeSnapshots: Record<string, string>;
  private readonly target?: string;
  private readonly instance?: string;
  private readonly fetchImpl: (input: string, init: RequestInit) => Promise<Response>;
  private readonly sleep: (ms: number) => Promise<void>;
  private readonly pollMs: number;
  private readonly toolboxUrls = new Map<string, string>();

  constructor(opts: DaytonaProviderOptions) {
    this.apiKey = (opts.apiKey ?? "").trim();
    this.apiUrl = (opts.apiUrl ?? DAYTONA_DEFAULT_API_URL).replace(/\/+$/, "");
    this.snapshot = opts.snapshot ?? DAYTONA_DEFAULT_SNAPSHOT;
    this.sizeSnapshots = opts.sizeSnapshots ?? {};
    this.target = opts.target;
    this.instance = opts.instance;
    this.fetchImpl = opts.fetch ?? ((input, init) => fetch(input, init));
    this.sleep = opts.sleep ?? ((ms) => Bun.sleep(ms));
    this.pollMs = opts.pollIntervalMs ?? 2_000;
  }

  // ---------------------------------------------------------------- HTTP

  requireApiKey(): void {
    if (!this.apiKey) throw new Error(DAYTONA_MISSING_KEY_MESSAGE);
  }

  private async request<T>(
    method: string,
    url: string,
    opts: { json?: unknown; body?: BodyInit; timeoutMs?: number; raw?: boolean } = {},
  ): Promise<T> {
    this.requireApiKey();
    const full = url.startsWith("http") ? url : `${this.apiUrl}${url}`;
    const init: RequestInit & { timeout?: boolean } = {
      method,
      headers: {
        Authorization: `Bearer ${this.apiKey}`,
        ...(opts.json !== undefined ? { "Content-Type": "application/json" } : {}),
      },
      body: opts.json !== undefined ? JSON.stringify(opts.json) : opts.body,
      signal: AbortSignal.timeout(opts.timeoutMs ?? 30_000),
      timeout: false,
    };
    let res: Response;
    try {
      res = await this.fetchImpl(full, init);
    } catch (err) {
      const reason = err instanceof Error ? (err.name === "TimeoutError" ? "timed out" : err.message) : String(err);
      // Never echo the body: exec commands can carry boot secrets
      throw new Error(`daytona ${method} ${redactPath(full)} failed: ${reason}`);
    }
    if (opts.raw) {
      if (!res.ok) throw new DaytonaHttpError(`daytona ${method} ${redactPath(full)} failed: HTTP ${res.status}`, res.status);
      return res as unknown as T;
    }
    const text = await res.text();
    let data: unknown;
    try {
      data = text ? JSON.parse(text) : undefined;
    } catch {
      data = undefined;
    }
    if (!res.ok) {
      const msg = (data as { message?: unknown } | undefined)?.message;
      const detail = typeof msg === "string" ? msg.slice(0, 200) : Array.isArray(msg) ? msg.join("; ").slice(0, 200) : "";
      throw new DaytonaHttpError(`daytona ${method} ${redactPath(full)} failed: HTTP ${res.status}${detail ? ` (${detail})` : ""}`, res.status);
    }
    return data as T;
  }

  private get(id: string): Promise<DaytonaSandbox> {
    return this.request<DaytonaSandbox>("GET", `/sandbox/${encodeURIComponent(id)}`);
  }

  private ownedBy(sb: DaytonaSandbox): boolean {
    const l = sb.labels ?? {};
    if (l[DAYTONA_OWNER_LABEL] !== DAYTONA_OWNER_VALUE) return false;
    return !this.instance || l["t3s-instance"] === this.instance;
  }

  // ----------------------------------------------------------- Lifecycle

  /** Snapshot for a Sentinel size; unknown sizes use the default snapshot. */
  resolveSnapshot(size: string, fromSnapshot?: string): string {
    return fromSnapshot ?? this.sizeSnapshots[size] ?? this.snapshot;
  }

  async create(opts: CreateSandboxOptions): Promise<string> {
    const labels: Record<string, string> = {
      ...(opts.labels ?? {}),
      [DAYTONA_OWNER_LABEL]: DAYTONA_OWNER_VALUE,
      [DAYTONA_NAME_LABEL]: opts.name,
      ...(this.instance ? { "t3s-instance": this.instance } : {}),
    };
    const sb = await this.request<DaytonaSandbox>("POST", "/sandbox", {
      json: {
        snapshot: this.resolveSnapshot(opts.size, opts.fromSnapshot),
        labels,
        ...(this.target ? { target: this.target } : {}),
        // The Hub decides when a VM sleeps or goes away; Daytona's idle timer ignores busy agents
        autoStopInterval: 0,
        autoArchiveInterval: 0,
        autoDeleteInterval: -1,
      },
      timeoutMs: 60_000,
    });
    if (!sb?.id) throw new Error("daytona POST /sandbox returned no id");
    try {
      await this.waitForState(sb.id, ["started"], 300_000, `start ${opts.name}`);
      // Sentinel's default workdirs (repos added from T3, Klav) live under /home/user
      await this.execOk(sb.id, "sudo -n mkdir -p /home/user && sudo -n chown \"$(id -u):$(id -g)\" /home/user", 60);
    } catch (err) {
      await this.delete(sb.id).catch(() => {});
      throw err;
    }
    return sb.id;
  }

  async info(id: string): Promise<SandboxInfo> {
    return toInfo(await this.get(id));
  }

  /** Only sandboxes this provider created (owner label), under their Sentinel names. */
  async list(): Promise<SandboxInfo[]> {
    const labels = JSON.stringify({
      [DAYTONA_OWNER_LABEL]: DAYTONA_OWNER_VALUE,
      ...(this.instance ? { "t3s-instance": this.instance } : {}),
    });
    const out: SandboxInfo[] = [];
    let cursor: string | null = null;
    for (let page = 0; page < 50; page++) {
      const query: string = `labels=${encodeURIComponent(labels)}${cursor ? `&cursor=${encodeURIComponent(cursor)}` : ""}`;
      const res: { items?: DaytonaSandbox[]; nextCursor?: string | null } | DaytonaSandbox[] = await this.request(
        "GET",
        `/sandbox?${query}`,
      );
      const items = Array.isArray(res) ? res : (res.items ?? []);
      // Filtered again here: never trust a server-side filter with the reaper's delete list
      for (const sb of items) if (this.ownedBy(sb) && sb.state !== "destroyed" && sb.state !== "destroying") out.push(toInfo(sb));
      cursor = Array.isArray(res) ? null : (res.nextCursor ?? null);
      if (!cursor) break;
    }
    return out;
  }

  async delete(id: string): Promise<void> {
    try {
      await this.request("DELETE", `/sandbox/${encodeURIComponent(id)}`, { timeoutMs: 60_000 });
    } catch (err) {
      if (err instanceof DaytonaHttpError && err.status === 404) return;
      throw err;
    }
    this.toolboxUrls.delete(id);
  }

  async pause(id: string): Promise<void> {
    const state = (await this.get(id)).state;
    if (state !== "stopped" && state !== "stopping" && state !== "archived") {
      await this.request("POST", `/sandbox/${encodeURIComponent(id)}/stop`, { timeoutMs: 60_000 });
    }
    await this.waitForState(id, ["stopped", "archived"], 180_000, `stop ${id}`);
  }

  async resume(id: string, _size: string): Promise<ResumeResult> {
    let state: string | undefined;
    try {
      state = (await this.get(id)).state;
    } catch (err) {
      if (err instanceof DaytonaHttpError && err.status === 404) return "data_expired";
      throw err;
    }
    // Only a sandbox that is gone has lost its disk. `error` / `build_failed` can be transient and
    // the disk may still be there: fail the wake (the Hub retries with backoff) instead of reporting
    // it expired, which makes the Hub delete the sandbox.
    if (state === "destroyed" || state === "destroying") return "data_expired";
    if (state === "error" || state === "build_failed") {
      const sb = await this.get(id).catch(() => null);
      throw new Error(`daytona sandbox ${id} is ${state}${sb?.errorReason ? ` (${sb.errorReason})` : ""}; not resuming it, its disk is kept`);
    }
    if (state !== "started") {
      if (state === "stopping") await this.waitForState(id, ["stopped", "archived"], 180_000, `stop ${id}`);
      if (state !== "starting" && state !== "restoring") {
        await this.request("POST", `/sandbox/${encodeURIComponent(id)}/start`, { timeoutMs: 120_000 });
      }
      // An archived sandbox restores its disk from object storage first: allow longer
      await this.waitForState(id, ["started"], 600_000, `start ${id}`);
    }
    // Processes died with the stop: relaunch the supervisor loops (each one is flock-guarded, so
    // this is a no-op for any still running). No supervisor scripts means provisioning never
    // finished; the disk still exists, so that is a failed wake, not an expired sandbox.
    const check = await this.exec(
      id,
      'shopt -s nullglob; set -- ~/.t3-sentinel/*-supervisor.sh; ' +
        'if [ $# -eq 0 ]; then echo t3s-resume:missing; exit 0; fi; ' +
        'for s in "$@"; do nohup setsid bash "$s" </dev/null >/dev/null 2>&1 & done; ' +
        'for _ in $(seq 1 120); do curl -sf --max-time 3 -o /dev/null http://127.0.0.1:3773/.well-known/t3/environment && { echo t3s-resume:ok; exit 0; }; sleep 0.5; done; ' +
        'echo t3s-resume:slow',
      90,
    );
    const verdict = check.stdout.match(/t3s-resume:(ok|missing|slow)/)?.[1];
    if (verdict === "ok" || verdict === "slow") return "resumed";
    if (verdict === "missing") throw new Error(`daytona sandbox ${id} has no supervisor scripts (provisioning never finished); not resuming it`);
    throw new Error(`daytona resume check on ${id} gave no verdict (exit ${check.exitCode})`);
  }

  private pollsFor(ms: number, pollMs = this.pollMs): number {
    return Math.max(1, Math.ceil(ms / Math.max(1, pollMs)));
  }

  private async waitForState(id: string, want: string[], timeoutMs: number, what: string): Promise<void> {
    const maxPolls = this.pollsFor(timeoutMs);
    let last: string | undefined;
    for (let poll = 0; ; poll++) {
      const sb = await this.get(id);
      last = sb.state;
      if (sb.toolboxProxyUrl) this.toolboxUrls.set(id, sb.toolboxProxyUrl);
      if (last && want.includes(last)) return;
      if (last === "error" || last === "build_failed" || last === "destroyed" || last === "destroying") {
        throw new Error(`daytona sandbox ${id} is ${last}${sb.errorReason ? ` (${sb.errorReason})` : ""} (waiting to ${what})`);
      }
      if (poll >= maxPolls) break;
      await this.sleep(this.pollMs);
    }
    throw new Error(`Timed out waiting for daytona sandbox ${id} to ${what} (last state ${last ?? "unknown"})`);
  }

  async exposePort(id: string, port: number): Promise<ExposedEndpoint> {
    const res = await this.request<{ url?: string; token?: string }>(
      "GET",
      `/sandbox/${encodeURIComponent(id)}/ports/${port}/preview-url`,
    );
    if (!res?.url) throw new Error(`daytona returned no preview URL for port ${port} on ${id}`);
    return {
      url: res.url.replace(/\/+$/, ""),
      headers: {
        ...(res.token ? { "x-daytona-preview-token": res.token } : {}),
        // Skips Daytona's browser interstitial on preview URLs
        "X-Daytona-Skip-Preview-Warning": "true",
      },
    };
  }

  // ---------------------------------------------------------------- Exec

  private async toolbox(id: string): Promise<string> {
    let base = this.toolboxUrls.get(id);
    if (!base) {
      base = (await this.get(id)).toolboxProxyUrl;
      if (!base) throw new Error(`daytona sandbox ${id} has no toolbox URL`);
      this.toolboxUrls.set(id, base);
    }
    return `${base.replace(/\/+$/, "")}/${encodeURIComponent(id)}`;
  }

  /** One toolbox `process/execute` call; Daytona merges stdout and stderr into `result`. */
  private async rawExec(id: string, command: string, timeoutSecs: number): Promise<ExecResult> {
    const timeout = Math.max(1, Math.ceil(timeoutSecs));
    const res = await this.request<{ exitCode?: number | null; result?: string }>(
      "POST",
      `${await this.toolbox(id)}/process/execute`,
      { json: { command, timeout }, timeoutMs: (timeout + 60) * 1000 },
    );
    const exitCode = typeof res?.exitCode === "number" ? res.exitCode : null;
    const output = res?.result ?? "";
    return { exitCode, stdout: output, stderr: exitCode === 0 ? "" : output };
  }

  async exec(id: string, script: string, timeoutSecs = 120): Promise<ExecResult> {
    // `cd` on its own line: `cd ~ && cmd &` would background a subshell that holds the output pipe
    const inline = `bash -lc ${shellQuote(`cd ~\n${script}`)}`;
    if (timeoutSecs <= DAYTONA_MAX_INLINE_EXEC_SECS && inline.length <= MAX_INLINE_COMMAND_CHARS) {
      return this.rawExec(id, inline, timeoutSecs);
    }
    // Long or slow: stage the script as a file, run it detached, poll its exit code
    const dir = `/tmp/t3s-exec-${randomBytes(8).toString("hex")}`;
    await this.uploadBytes(id, Buffer.from(script, "utf8"), `${dir}/script.sh`);
    try {
      if (timeoutSecs <= DAYTONA_MAX_INLINE_EXEC_SECS) {
        return await this.rawExec(id, `bash -lc ${shellQuote(`cd ~ && bash -l ${dir}/script.sh`)}`, timeoutSecs);
      }
      const inner = `cd ~ && bash -l ${dir}/script.sh >${dir}/stdout 2>${dir}/stderr </dev/null; echo $? >${dir}/rc.tmp; mv ${dir}/rc.tmp ${dir}/rc`;
      await this.rawExec(
        id,
        `bash -c ${shellQuote(`nohup setsid timeout -k 10 ${Math.ceil(timeoutSecs)} bash -c ${shellQuote(inner)} </dev/null >/dev/null 2>&1 &`)}`,
        30,
      );
      const pollMs = Math.max(this.pollMs, 3_000);
      const maxPolls = this.pollsFor((timeoutSecs + 30) * 1000, pollMs);
      for (let poll = 0; ; poll++) {
        const probe = await this.rawExec(id, `cat ${dir}/rc`, 30);
        const rc = probe.stdout.trim();
        if (probe.exitCode === 0 && /^\d+$/.test(rc)) {
          const stdout = (await this.rawExec(id, `tail -c 1048576 ${dir}/stdout`, 60)).stdout;
          const stderr = (await this.rawExec(id, `tail -c 65536 ${dir}/stderr`, 60)).stdout;
          return { exitCode: Number(rc), stdout, stderr };
        }
        if (poll >= maxPolls) {
          return { exitCode: null, stdout: "", stderr: `[daytona] command timed out after ${timeoutSecs}s` };
        }
        await this.sleep(pollMs);
      }
    } finally {
      await this.rawExec(id, `rm -rf ${dir}`, 30).catch(() => {});
    }
  }

  async execOk(id: string, script: string, timeoutSecs = 120): Promise<string> {
    const r = await this.exec(id, script, timeoutSecs);
    if (r.exitCode !== 0) {
      throw new Error(`remote command failed (exit ${r.exitCode}): ${(r.stderr.trim() || r.stdout.trim()).slice(-600)}`);
    }
    return r.stdout;
  }

  private resolveRemotePath(remotePath: string): string {
    if (remotePath === "~") return this.home;
    if (remotePath.startsWith("~/")) return `${this.home}/${remotePath.slice(2)}`;
    if (!remotePath.startsWith("/")) return `${this.home}/${remotePath}`;
    return remotePath;
  }

  private async uploadBytes(id: string, bytes: Uint8Array, remotePath: string): Promise<void> {
    const dest = this.resolveRemotePath(remotePath);
    const form = new FormData();
    form.append("file", new Blob([new Uint8Array(bytes)]), "upload");
    // The toolbox creates missing parent directories
    await this.request("POST", `${await this.toolbox(id)}/files/upload?path=${encodeURIComponent(dest)}`, {
      body: form,
      timeoutMs: 120_000,
    });
    await this.rawExec(id, `chmod 600 ${shellQuote(dest)}`, 30);
  }

  async upload(id: string, localPath: string, remotePath: string): Promise<void> {
    await this.uploadBytes(id, readFileSync(localPath), remotePath);
  }

  async download(id: string, remotePath: string, localPath: string, timeoutSecs = 120): Promise<void> {
    const res = await this.request<Response>(
      "GET",
      `${await this.toolbox(id)}/files/download?path=${encodeURIComponent(this.resolveRemotePath(remotePath))}`,
      { raw: true, timeoutMs: timeoutSecs * 1000 },
    );
    writeFileSync(localPath, new Uint8Array(await res.arrayBuffer()), { mode: 0o600 });
  }
}

function toInfo(sb: DaytonaSandbox): SandboxInfo {
  return {
    id: sb.id,
    name: sb.labels?.[DAYTONA_NAME_LABEL] ?? sb.id,
    state: normalizeState(sb.state),
    stoppedAt: sb.state === "stopped" || sb.state === "archived" ? (sb.updatedAt ?? null) : null,
  };
}

/** The reaper acts on "running" and "stopped"; Daytona says "started", and "archived" is a cold stop. */
function normalizeState(state: string | undefined): string {
  if (!state) return "unknown";
  if (state === "started") return "running";
  if (state === "archived") return "stopped";
  return state;
}

/** Drops query strings (paths, labels) from error messages. */
function redactPath(url: string): string {
  return url.split("?")[0]!;
}

function shellQuote(s: string): string {
  return `'${s.replace(/'/g, `'\\''`)}'`;
}
