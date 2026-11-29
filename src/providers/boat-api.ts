import { randomUUID } from "node:crypto";
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { dirname } from "node:path";
import { BOAT_DEFAULT_API_BASE, type BoatOAuthManager } from "../boat-oauth.ts";
import {
  isLiveSandboxState,
  LIVE_SANDBOX_STATES,
  type CommandOptions,
  type CreateSandboxOptions,
  type ExecResult,
  type ExposedEndpoint,
  type ProviderCapability,
  type ResumeResult,
  type SandboxInfo,
  type SandboxProvider,
} from "./types.ts";

export interface BoatApiProviderOptions {
  /** Static Boat API key (`boat_...`). Optional when `oauth` is provided. */
  apiKey?: string;
  /** Sign in with Boat OAuth 2 + PKCE manager (preferred for zero-key, rotating-token auth). */
  oauth?: BoatOAuthManager;
  /** Override REST API base URL (default `https://boat.dev/api/v1`). */
  baseUrl?: string;
  /** Optional default organization ID/slug (`X-Boat-Org`). Overrides OAuth's active org when set. */
  org?: string;
  /** Port visibility when exposing T3 server (`"private"` default, or `"public"`). */
  hostVisibility?: "public" | "private";
  /** Custom fetch implementation for tests. */
  fetch?: (input: string | URL, init?: RequestInit) => Promise<Response>;
  /** Poll interval in ms when waiting for sandbox/snapshot transitions (default 1500ms). */
  pollIntervalMs?: number;
  /** How long `create`/`resume` wait for the VM to come up (`running` or `idle`) (default 300000ms). */
  readyTimeoutMs?: number;
  /**
   * Optional Boat CLI used to delete VMs this OAuth app did not create (Boat answers
   * `403 api_key_action_forbidden` for those). Usually a `BoatProvider` built from `boat.bin`.
   */
  cliFallback?: { delete(id: string): Promise<void> };
}

type FetchLike = (input: string | URL, init?: RequestInit) => Promise<Response>;

const REMOTE_HOME = "/home/user";

class BoatApiError extends Error {
  constructor(
    message: string,
    readonly status: number,
    readonly code?: string,
  ) {
    super(message);
  }
}

function normalizeRemotePath(remotePath: string): string {
  if (remotePath === "~") return REMOTE_HOME;
  if (remotePath.startsWith("~/")) return `${REMOTE_HOME}${remotePath.slice(1)}`;
  return remotePath;
}

function shellQuote(s: string): string {
  return `'${s.replace(/'/g, `'\\''`)}'`;
}

/**
 * Pure-HTTP Boat REST API provider (`https://boat.dev/api/v1`) supporting **Sign in with Boat**
 * (OAuth 2 + PKCE with rotating refresh tokens) or scoped `boat_` API keys.
 *
 * Advantages over shelling out to the `boat` CLI:
 * - Zero local CLI binary required (runs anywhere: Docker, LXC, VPS, or serverless).
 * - Dynamic capabilities based on the OAuth scopes granted by the user.
 * - Direct signed-URL file transfer (`upload-url` / `download-url`) and lightweight `GET /saved-snapshots`.
 */
export class BoatApiProvider implements SandboxProvider {
  readonly name = "boat-api";
  readonly baseUrl: string;
  readonly hostVisibility: "public" | "private";
  /** TTL for caching `GET /saved-snapshots` (invalidated on `saveSnapshot`). */
  snapshotCacheTtlMs = 60_000;
  private snapshotCache: { names: string[]; at: number } | null = null;
  private readonly fetchImpl: FetchLike;
  private readonly pollIntervalMs: number;
  private readonly readyTimeoutMs: number;
  private readonly staticApiKey?: string;
  private readonly defaultOrg?: string;
  readonly oauth?: BoatOAuthManager;
  readonly cliFallback?: { delete(id: string): Promise<void> };

  constructor(opts: BoatApiProviderOptions = {}) {
    this.baseUrl = (opts.baseUrl ?? BOAT_DEFAULT_API_BASE).replace(/\/+$/, "");
    this.hostVisibility = opts.hostVisibility ?? "private";
    this.fetchImpl = opts.fetch ?? ((input, init) => fetch(input, init));
    this.pollIntervalMs = opts.pollIntervalMs ?? 1_500;
    this.readyTimeoutMs = opts.readyTimeoutMs ?? 300_000;
    this.staticApiKey = opts.apiKey?.trim() || undefined;
    this.defaultOrg = opts.org?.trim() || undefined;
    this.oauth = opts.oauth;
    this.cliFallback = opts.cliFallback;
  }

  /** Capabilities dynamically reflect granted OAuth scopes when authenticated via Sign in with Boat. */
  get capabilities(): ReadonlySet<ProviderCapability> {
    const caps = new Set<ProviderCapability>();
    if (!this.oauth || (this.oauth.hasScope("sandbox.stop") && this.oauth.hasScope("sandbox.resume"))) {
      caps.add("pause");
    }
    if (!this.oauth || (this.oauth.hasScope("snapshot.read") && this.oauth.hasScope("snapshot.write"))) {
      caps.add("snapshots");
    }
    if (!this.oauth || this.oauth.hasScope("host")) {
      caps.add("private-preview");
    }
    return caps;
  }

  invalidateSnapshotCache(): void {
    this.snapshotCache = null;
  }

  private async resolveToken(forceRefresh = false): Promise<string> {
    if (this.oauth && (this.oauth.isConnected() || !this.staticApiKey)) {
      return this.oauth.getValidAccessToken(forceRefresh);
    }
    if (this.staticApiKey) return this.staticApiKey;
    throw new Error("Boat API credentials missing: connect Sign in with Boat in the dashboard or set BOAT_API_KEY.");
  }

  private resolveOrg(): string | null {
    return this.defaultOrg ?? this.oauth?.getActiveOrg() ?? null;
  }

  private async requestJson<T>(
    method: string,
    path: string,
    opts: {
      body?: unknown;
      headers?: Record<string, string>;
      timeoutMs?: number;
      signal?: AbortSignal;
      allowStatuses?: number[];
    } = {},
  ): Promise<{ status: number; data: T }> {
    const attempt = async (forceRefresh: boolean) => {
      const token = await this.resolveToken(forceRefresh);
      const headers: Record<string, string> = {
        authorization: `Bearer ${token}`,
        accept: "application/json",
        ...(opts.body !== undefined ? { "content-type": "application/json" } : {}),
        ...(opts.headers ?? {}),
      };
      const org = this.resolveOrg();
      if (org && !headers["X-Boat-Org"] && !headers["x-boat-org"]) {
        headers["X-Boat-Org"] = org;
      }
      const timeoutSignal = AbortSignal.timeout(opts.timeoutMs ?? 60_000);
      const signal = opts.signal ? AbortSignal.any([opts.signal, timeoutSignal]) : timeoutSignal;
      const res = await this.fetchImpl(`${this.baseUrl}${path}`, {
        method,
        headers,
        body: opts.body !== undefined ? JSON.stringify(opts.body) : undefined,
        signal,
      });
      const text = await res.text();
      let parsed: unknown = {};
      try {
        parsed = text ? JSON.parse(text) : {};
      } catch {
        parsed = { message: text.slice(0, 400) };
      }
      return { status: res.status, ok: res.ok, data: parsed as T };
    };

    let res = await attempt(false);
    if (res.status === 401 && this.oauth?.isConnected()) {
      res = await attempt(true);
    }
    if (!res.ok && !opts.allowStatuses?.includes(res.status)) {
      const errObj = res.data as { code?: string; message?: string; error?: { code?: string; message?: string } | string };
      const code = errObj?.code ?? (typeof errObj?.error === "object" ? errObj.error?.code : undefined);
      const msg =
        errObj?.message ??
        (typeof errObj?.error === "object" ? errObj.error?.message : typeof errObj?.error === "string" ? errObj.error : undefined) ??
        `HTTP ${res.status}`;
      throw new BoatApiError(`Boat API ${method} ${path} failed (${res.status}${code ? ` ${code}` : ""}): ${msg}`, res.status, code);
    }
    return { status: res.status, data: res.data };
  }

  private static normalizeState(state: string | undefined): string {
    if (state === "archived") return "stopped";
    return state ?? "unknown";
  }

  private async waitForState(
    id: string,
    targetStates: readonly string[],
    timeoutMs: number,
    signal?: AbortSignal,
  ): Promise<SandboxInfo> {
    const deadline = Date.now() + timeoutMs;
    while (Date.now() < deadline) {
      if (signal?.aborted) throw new Error(`boat-api waitForState(${id}) aborted`);
      const info = await this.info(id);
      if (targetStates.includes(info.state)) return info;
      if (info.state === "error" || info.state === "failed" || info.state === "deleted") {
        throw new Error(`Boat sandbox ${id} entered terminal state "${info.state}"`);
      }
      await Bun.sleep(this.pollIntervalMs);
    }
    throw new Error(`Timed out waiting for Boat sandbox ${id} to reach ${targetStates.join("/")}`);
  }

  async create(opts: CreateSandboxOptions): Promise<string> {
    const body: Record<string, unknown> = {
      name: opts.name,
      type: opts.size,
      ttlSeconds: null,
      ...(opts.fromSnapshot ? { from: opts.fromSnapshot } : {}),
    };
    const { data } = await this.requestJson<{ sandbox?: { id?: string; state?: string } }>("POST", "/sandboxes", {
      body,
      headers: { "Idempotency-Key": randomUUID() },
      timeoutMs: 60_000,
    });
    const id = data.sandbox?.id;
    if (!id) throw new Error("Boat API POST /sandboxes returned no sandbox.id");
    // Boat reports a ready VM as `idle` (nothing busy in it) as often as `running`: both mean it is up
    if (!isLiveSandboxState(BoatApiProvider.normalizeState(data.sandbox?.state))) {
      await this.waitForState(id, LIVE_SANDBOX_STATES, this.readyTimeoutMs);
    }
    return id;
  }

  async info(id: string): Promise<SandboxInfo> {
    const { data } = await this.requestJson<{
      sandbox?: { id: string; name?: string; state?: string; archivedAt?: string | null; stoppedAt?: string | null; updatedAt?: string | null };
    }>("GET", `/sandboxes/${encodeURIComponent(id)}`, { timeoutMs: 20_000 });
    const sb = data.sandbox;
    if (!sb?.id) throw new Error(`Boat API GET /sandboxes/${id} returned no sandbox`);
    return {
      id: sb.id,
      name: sb.name ?? sb.id,
      state: BoatApiProvider.normalizeState(sb.state),
      stoppedAt: sb.stoppedAt ?? sb.archivedAt ?? null,
    };
  }

  async list(): Promise<SandboxInfo[]> {
    const { data } = await this.requestJson<{
      sandboxes?: Array<{ id: string; name?: string; state?: string; archivedAt?: string | null; stoppedAt?: string | null }>;
    }>("GET", "/sandboxes", { timeoutMs: 20_000 });
    return (data.sandboxes ?? []).map((sb) => ({
      id: sb.id,
      name: sb.name ?? sb.id,
      state: BoatApiProvider.normalizeState(sb.state),
      stoppedAt: sb.stoppedAt ?? sb.archivedAt ?? null,
    }));
  }

  async pause(id: string): Promise<void> {
    await this.requestJson("POST", `/sandboxes/${encodeURIComponent(id)}/stop`, {
      body: {},
      timeoutMs: 90_000,
    });
  }

  async resume(id: string, size: string): Promise<ResumeResult> {
    const res = await this.requestJson<{ code?: string; message?: string; error?: { code?: string; message?: string } }>(
      "POST",
      `/sandboxes/${encodeURIComponent(id)}/resume`,
      {
        body: { type: size, ttlSeconds: null },
        timeoutMs: 60_000,
        allowStatuses: [409],
      },
    );
    if (res.status === 409) {
      const code = res.data?.code ?? res.data?.error?.code ?? "";
      const msg = res.data?.message ?? res.data?.error?.message ?? "";
      if (code === "snapshot_data_expired" || msg.includes("snapshot_data_expired")) {
        return "data_expired";
      }
      throw new Error(`boat-api resume failed (409 ${code}): ${msg}`);
    }
    await this.waitForState(id, LIVE_SANDBOX_STATES, this.readyTimeoutMs);
    return "resumed";
  }

  async delete(id: string): Promise<void> {
    try {
      await this.requestJson("DELETE", `/sandboxes/${encodeURIComponent(id)}`, {
        headers: { "X-Ascii-Confirm-Delete": id },
        timeoutMs: 60_000,
        allowStatuses: [404],
      });
    } catch (err) {
      if (!(err instanceof BoatApiError && err.status === 403 && err.code === "api_key_action_forbidden")) throw err;
      await this.deleteForeignSandbox(id, err);
    }
  }

  /**
   * The OAuth token may delete only sandboxes it created (`sandbox.delete-own`), so VMs made earlier by
   * the Boat CLI come back 403. Stop them through the API (so they stop billing), then delete with the CLI
   * when one is configured. Throws when the VM is still there, so the caller keeps it in `pendingDeletes`.
   */
  private async deleteForeignSandbox(id: string, forbidden: BoatApiError): Promise<void> {
    console.warn(`[boat-api] delete of ${id} forbidden (VM created outside this app); stopping it first`);
    let state: string | undefined;
    try {
      state = (await this.info(id)).state;
    } catch {
      // Unknown state: try the stop anyway
    }
    if (state === "stopped") {
      console.log(`[boat-api] ${id} is already stopped`);
    } else {
      try {
        await this.pause(id);
        console.log(`[boat-api] stopped ${id}`);
      } catch (stopErr) {
        console.warn(`[boat-api] stop of ${id} failed, still trying the CLI delete:`, stopErr);
      }
    }
    if (!this.cliFallback) {
      console.warn(`[boat-api] no Boat CLI fallback (boat.bin) configured; ${id} stays in the delete queue`);
      throw forbidden;
    }
    try {
      await this.cliFallback.delete(id);
    } catch (cliErr) {
      console.warn(`[boat-api] CLI delete of ${id} failed:`, cliErr);
      throw new Error(`${forbidden.message}; Boat CLI delete fallback also failed: ${String(cliErr)}`);
    }
    console.log(`[boat-api] deleted ${id} with the Boat CLI`);
  }

  async listSnapshots(opts?: { fresh?: boolean }): Promise<string[]> {
    if (
      !opts?.fresh &&
      this.snapshotCache &&
      this.snapshotCacheTtlMs > 0 &&
      Date.now() - this.snapshotCache.at < this.snapshotCacheTtlMs
    ) {
      return [...this.snapshotCache.names];
    }
    const { data } = await this.requestJson<{ snapshots?: Array<{ name: string; status?: string }> }>(
      "GET",
      "/saved-snapshots",
      { timeoutMs: 20_000 },
    );
    const names = (data.snapshots ?? [])
      .filter((s) => !s.status || s.status === "ready")
      .map((s) => s.name);
    this.snapshotCache = { names, at: Date.now() };
    return [...names];
  }

  async saveSnapshot(id: string, name: string): Promise<void> {
    const { data } = await this.requestJson<{ snapshot?: { status?: string; error?: string } }>(
      "POST",
      "/saved-snapshots",
      {
        body: { sandboxId: id, name },
        timeoutMs: 60_000,
      },
    );
    if (data.snapshot?.status !== "ready") {
      const deadline = Date.now() + 10 * 60_000;
      while (Date.now() < deadline) {
        await Bun.sleep(this.pollIntervalMs);
        const poll = await this.requestJson<{ snapshot?: { status?: string; error?: string } }>(
          "GET",
          `/saved-snapshots/${encodeURIComponent(name)}`,
          { timeoutMs: 20_000 },
        );
        const st = poll.data.snapshot?.status;
        if (st === "ready") break;
        if (st === "failed") {
          throw new Error(`Boat saved snapshot "${name}" failed: ${poll.data.snapshot?.error ?? "unknown error"}`);
        }
        if (Date.now() >= deadline) {
          throw new Error(`Timed out waiting for Boat saved snapshot "${name}" to become ready`);
        }
      }
    }
    this.invalidateSnapshotCache();
  }

  async exposePort(
    id: string,
    port: number,
    opts?: { visibility?: "private" | "public" },
  ): Promise<ExposedEndpoint> {
    const visibility = opts?.visibility ?? this.hostVisibility;
    const { data } = await this.requestJson<{ url?: string }>(
      "POST",
      `/sandboxes/${encodeURIComponent(id)}/host`,
      {
        body: { port, public: visibility === "public", localhost: true },
        timeoutMs: 60_000,
      },
    );
    if (!data.url) throw new Error(`Boat API POST /sandboxes/${id}/host returned no url`);
    if (visibility === "public") {
      return { url: data.url.replace(/\/+$/, "") };
    }

    const parsedUrl = new URL(data.url);
    const headers: Record<string, string> = {};
    if (parsedUrl.search) {
      const probe = await this.fetchImpl(data.url, {
        method: "GET",
        redirect: "manual",
        signal: AbortSignal.timeout(15_000),
      });
      const rawSetCookies: string[] =
        typeof (probe.headers as Headers & { getSetCookie?: () => string[] }).getSetCookie === "function"
          ? (probe.headers as Headers & { getSetCookie: () => string[] }).getSetCookie()
          : [probe.headers.get("set-cookie") ?? ""].filter(Boolean);
      const cookiePairs = rawSetCookies
        .map((c) => c.split(";")[0]?.trim())
        .filter((c): c is string => Boolean(c && c.includes("=")));
      if (cookiePairs.length > 0) {
        headers.cookie = cookiePairs.join("; ");
      }
    }
    const baseUrl = `${parsedUrl.origin}${parsedUrl.pathname}`.replace(/\/+$/, "");
    if (Object.keys(headers).length === 0) {
      throw new Error(`Boat API private host returned no gate cookie for ${id} (refusing insecure fallback)`);
    }
    return { url: baseUrl, headers };
  }

  async exec(id: string, script: string, timeoutSecs = 120, opts?: CommandOptions): Promise<ExecResult> {
    const command = `bash -lc ${shellQuote(script)}`;
    if (timeoutSecs <= 600) {
      const { data } = await this.requestJson<{
        exitCode?: number | null;
        stdout?: string;
        stderr?: string;
      }>("POST", `/sandboxes/${encodeURIComponent(id)}/commands`, {
        body: { command, timeoutSeconds: Math.max(1, Math.min(600, Math.ceil(timeoutSecs))) },
        timeoutMs: (Math.min(600, timeoutSecs) + 30) * 1000,
        signal: opts?.signal,
      });
      return {
        exitCode: data.exitCode ?? null,
        stdout: data.stdout ?? "",
        stderr: data.stderr ?? "",
      };
    }

    // Commands > 600s use Boat's detached command API + status polling (and DELETE on AbortSignal)
    const started = await this.requestJson<{ processId?: string; id?: string }>(
      "POST",
      `/sandboxes/${encodeURIComponent(id)}/commands`,
      {
        body: { command, detached: true },
        timeoutMs: 30_000,
        signal: opts?.signal,
      },
    );
    const processId = started.data.processId ?? started.data.id;
    if (!processId) throw new Error(`Boat API detached command returned no processId`);

    const onAbort = () => {
      void this.requestJson("DELETE", `/sandboxes/${encodeURIComponent(id)}/commands/${encodeURIComponent(processId)}`, {
        timeoutMs: 10_000,
      }).catch(() => {});
    };
    opts?.signal?.addEventListener("abort", onAbort, { once: true });

    const deadline = Date.now() + timeoutSecs * 1000;
    try {
      while (Date.now() < deadline) {
        if (opts?.signal?.aborted) throw new Error(`boat-api exec(${id}) aborted`);
        const poll = await this.requestJson<{
          status?: string;
          running?: boolean;
          exitCode?: number | null;
          stdout?: string;
          stderr?: string;
        }>("GET", `/sandboxes/${encodeURIComponent(id)}/commands/${encodeURIComponent(processId)}`, {
          timeoutMs: 20_000,
          signal: opts?.signal,
        });
        const done = poll.data.running === false || (poll.data.status !== undefined && poll.data.status !== "running");
        if (done) {
          return {
            exitCode: poll.data.exitCode ?? null,
            stdout: poll.data.stdout ?? "",
            stderr: poll.data.stderr ?? "",
          };
        }
        await Bun.sleep(this.pollIntervalMs);
      }
      onAbort();
      throw new Error(`Boat API detached command timed out after ${timeoutSecs}s`);
    } finally {
      opts?.signal?.removeEventListener("abort", onAbort);
    }
  }

  async execOk(id: string, script: string, timeoutSecs = 120, opts?: CommandOptions): Promise<string> {
    const r = await this.exec(id, script, timeoutSecs, opts);
    if (r.exitCode !== 0) {
      const detail = (r.stderr.trim() || r.stdout.trim()).slice(-600);
      throw new Error(`remote command failed (exit ${r.exitCode}): ${detail}`);
    }
    return r.stdout;
  }

  async upload(id: string, localPath: string, remotePath: string, opts?: CommandOptions): Promise<void> {
    const canonicalPath = normalizeRemotePath(remotePath);
    const { data } = await this.requestJson<{ url?: string; method?: string }>(
      "POST",
      `/sandboxes/${encodeURIComponent(id)}/files/upload-url`,
      {
        body: { path: canonicalPath },
        timeoutMs: 30_000,
        signal: opts?.signal,
      },
    );
    if (!data.url) throw new Error(`Boat API upload-url returned no url for ${canonicalPath}`);
    const bytes = readFileSync(localPath);
    const res = await this.fetchImpl(data.url, {
      method: data.method ?? "PUT",
      body: bytes,
      signal: opts?.signal ?? AbortSignal.timeout(120_000),
    });
    if (!res.ok) {
      throw new Error(`Boat signed upload to ${canonicalPath} failed: HTTP ${res.status}`);
    }
  }

  async download(id: string, remotePath: string, localPath: string, timeoutSecs = 60): Promise<void> {
    const canonicalPath = normalizeRemotePath(remotePath);
    const { data } = await this.requestJson<{ url?: string; method?: string }>(
      "POST",
      `/sandboxes/${encodeURIComponent(id)}/files/download-url`,
      {
        body: { path: canonicalPath },
        timeoutMs: 30_000,
      },
    );
    if (!data.url) throw new Error(`Boat API download-url returned no url for ${canonicalPath}`);
    const res = await this.fetchImpl(data.url, {
      method: data.method ?? "GET",
      signal: AbortSignal.timeout(timeoutSecs * 1000),
    });
    if (!res.ok) {
      throw new Error(`Boat signed download from ${canonicalPath} failed: HTTP ${res.status}`);
    }
    const buf = new Uint8Array(await res.arrayBuffer());
    mkdirSync(dirname(localPath), { recursive: true });
    writeFileSync(localPath, buf, { mode: 0o600 });
  }
}
