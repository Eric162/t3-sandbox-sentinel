import { randomUUID } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import type { ServerWebSocket } from "bun";
import {
  CLIENT_TOKEN_TTL_SECS,
  DEFAULT_T3_PERMISSIONS,
  DEFAULT_T3_SCOPES,
  SlotAuth,
  authenticateClient,
  hashToken,
  isAuthMcpClientAccess,
  mcpClientScopes,
  randomToken,
  type AuthMcpClientAccess,
  type TicketUse,
} from "./auth.ts";
import {
  asSandboxProvider,
  hasCapability,
  isLiveSandboxState,
  type LegacyBoatClient,
  type ResumeResult,
  type SandboxProvider,
} from "./providers/types.ts";
import {
  ROBOTS_TXT,
  applySecurityHeaders,
  clientIpFromRequest,
  rateLimitedResponse,
  type AuthRateLimiter,
} from "./security.ts";
import {
  DEFAULT_MAX_PARKED_SANDBOXES,
  DEFAULT_PARKED_TTL_HOURS,
  resolveAutoUpsizeConfig,
  resolveVmHealthThresholds,
  type ProjectConfig,
  type ProjectKlavConfig,
  type SentinelConfig,
} from "./config.ts";
import { DEFAULT_DISPATCH_TIMEOUT_MS, HubMcpHandler, formatRpcFailure, type HubParkRequest, type HubSandboxPhase } from "./hub-mcp.ts";
import { HubMcpOAuthHandler } from "./hub-mcp-oauth.ts";
import { isChildThreadRow, isLiveThreadRow, parkBlocker, vmCloseBlocker } from "./hub-park-guard.ts";
import { VmHealthMonitor, type VmHealthSandbox } from "./hub-vm-health.ts";
import {
  ASLEEP_RECORDED_COMMANDS,
  applyThreadCommandToRow,
  asleepRecordRefusal,
  overlayQueuedCommands,
  type HubQueuedCommand,
} from "./hub-asleep-commands.ts";
import { HubStagedAttachmentStore } from "./hub-staged-store.ts";
import {
  CACHED_READ_STREAMS,
  CACHED_READ_TAGS,
  DEFAULT_MAX_CACHED_ASSET_BYTES,
  DEFAULT_MAX_CACHED_READ_BYTES,
  MAX_RECORDED_READS_PER_TAG,
  ThreadReadStore,
  attachmentsIn,
  fetchCapped,
  isStandaloneStreamValue,
  readKey,
  recordedPayload,
  remainingMs,
  replayPayload,
  type CachedAsset,
  type ThreadReads,
} from "./hub-read-cache.ts";
import { HubShellStore } from "./hub-shell-store.ts";
import {
  ProviderSetupRouter,
  ProviderStatusBook,
  providerSetupBusyDetail,
  succeededSignIn,
  threadRunLoad,
  type VmRunLoad,
} from "./hub-providers.ts";
import { repositoryIdentityFor } from "./repository-identity.ts";
import { maskSelfUpdatingAdvisories } from "./provider-advisory.ts";
import { defaultBranchOfRefs, fallbackVcsRefs, isVcsRefsResult, templateVcsRefs } from "./vcs-refs.ts";
import {
  ATTACHMENT_UPLOAD_ROUTE_PREFIX,
  ATTACHMENT_UPLOAD_URL_TTL_MS,
  STAGED_ATTACHMENT_MAX_AGE_MS,
  StagedAttachmentLostError,
  isHubStagedAttachmentId,
  parseUploadRequest,
  replayUploadRequest,
  stagedAssetHeaders,
  stagedAttachmentId,
  type StagedAttachment,
} from "./hub-attachments.ts";
import {
  DEVICE_HUB_PREFIX,
  HubMediaProxy,
  MEDIA_GONE_CLOSE,
  MEDIA_RETRY_CLOSE,
  PREVIEW_STREAM_PREFIX,
  isMediaPath,
  mediaThreadId,
  newMediaWsData,
  withoutHubTicket,
  type HubMediaWsData,
  type MediaTarget,
  type PreviewStreamTuneOptions,
} from "./hub-media.ts";
import { HubPortGateway, PREVIEW_BOOTSTRAP_PATH, parseLoopbackPreviewUrl } from "./hub-port-gateway.ts";
import { HubTunnelProxy, PREVIEW_TUNNEL_PATH, type HubTunnelWsData } from "./hub-tunnel.ts";
import {
  buildPlaceholderThread,
  failPlaceholderThread,
  isQueueableMessage,
  placeholderInputFrom,
  projectionFromShell,
  restoredShellRow,
  wasStoppedMidRun,
  withHeldTurns,
  withStatusNotice,
  withPreparingRunProjection,
  withPreparingShell,
  withStoppedRunProjection,
  withStoppedRunShell,
  type HeldTurn,
  type PlaceholderInput,
  type StatusNotice,
} from "./hub-placeholder.ts";
import {
  applySettingsOverlay,
  applySettingsUpdate,
  describeSettingsUpdate,
  forwardableSettingsUpdate,
  isEmptySettingsOverlay,
  isFullServerSettings,
  overlayReplayCalls,
  parseSettingsUpdate,
  providersWithInstanceEnabled,
  recordSettingsUpdate,
  rewriteProjectIdsAndKeys,
  VM_SETTINGS_PATH,
  type SettingsUpdateInput,
} from "./hub-settings.ts";
import { releaseVmForwarder, type KlavClient } from "./klav.ts";
import {
  HubWakeCooldownError,
  redactForLog,
  wakeBackoffMs,
  type HubWakeEvent,
  type HubWakeListener,
} from "./hub-wake.ts";
import { BakeCancelledError, type LifecycleManager, type WatchdogEventPayload } from "./lifecycle.ts";
import { PROJECT_CLONE_DETAIL_MAX, bakeProgress, type BakeStep } from "./bake-progress.ts";
import { contractChatThreadId, contractThreadIds } from "./contract-routes.ts";
import {
  buildAutoProjectConfig,
  countsTowardHubLimit,
  type HubExpiredThreadRecord,
  type HubHeldTurnsRecord,
  type HubPendingLaunchRecord,
  type HubSandboxRecord,
  type HubWakeFailure,
  type StateStore,
} from "./state.ts";

type SelfUpdateStage = "downloading" | "installing";
type SelfUpdateResult = { targetVersion: string; method: "boot-service" };
type SelfUpdateOutcome = { ok: true; result: SelfUpdateResult } | { ok: false; reason: string };

/** Result of one in-place sandbox resize (stop, update size, resume the same sandbox). */
export type UpsizeResult =
  | {
      ok: true;
      sandboxId: string;
      previousSize: string;
      targetSize: string;
      upsizedAt: string;
      continuedThreadIds: string[];
      continueErrors: Record<string, string>;
    }
  | {
      ok: false;
      skipped: "not-found" | "already-target-size" | "already-upsized" | "invalid-phase" | "unsupported-provider";
      error?: string;
    };

/** One self-update round, shared by every request for its version while it is queued or running. */
interface SelfUpdateRun {
  stage: SelfUpdateStage | null;
  readonly listeners: Set<(stage: SelfUpdateStage) => void>;
  done: Promise<SelfUpdateOutcome>;
}
import { ensureT3Project } from "./t3rpc.ts";

export interface HubWsData {
  kind: "hub";
  clientId: string;
  /** Client opted into T3's `frameParts=1` chunking protocol for large RPC frames. */
  frameParts?: boolean;
  /** Streams this downstream client is subscribed to locally on the Hub: String(id) -> { rawId, tag, payload? }. */
  localStreams: Map<string, { rawId: string | number; tag: string; payload?: unknown }>;
  /** Active upstream-forwarded RPC requests owned by this client: String(clientReqId) -> { sandboxId, upReqId }. */
  upstreamRequests: Map<string, { sandboxId: string; upReqId: string }>;
}

/** Data of any socket the Hub upgrades: its RPC socket, media socket, or native preview tunnel socket. */
export type HubSocketData = HubWsData | HubMediaWsData | HubTunnelWsData;
export type { HubMediaWsData } from "./hub-media.ts";
export type { HubTunnelWsData } from "./hub-tunnel.ts";

/** An event stream the Hub opens on every open VM bridge for one client request. */
interface FanoutStream {
  rawId: string | number;
  tag: string;
  payload: unknown;
  /** sandboxId -> upstream request id on that VM. */
  upstream: Map<string, string>;
}

/** A client's merged `subscribeDiscoveredLocalServers` stream, fanned out to every running VM. */
interface DiscoveredServersStream {
  rawId: string | number;
  payload: unknown;
  /** sandboxId -> upstream request id on that VM. */
  upstream: Map<string, string>;
}

interface RpcClientFrame {
  _tag: "Request" | "Ack" | "Interrupt" | "Ping" | "Pong" | string;
  id?: string | number;
  requestId?: string | number;
  tag?: string;
  payload?: unknown;
  headers?: unknown;
}

interface RpcServerFrame {
  _tag: "Chunk" | "Exit" | "Pong" | "Ping" | "Defect" | string;
  requestId?: string | number;
  values?: unknown[];
  exit?: { _tag: "Success"; value: unknown } | { _tag: "Failure"; cause: unknown };
  defect?: unknown;
}

interface PendingUpstreamCall {
  resolve?: (exit: { _tag: "Success"; value: unknown } | { _tag: "Failure"; cause: unknown }) => void;
  onChunk?: (values: unknown[]) => void;
  clientWs?: ServerWebSocket<HubWsData>;
  clientReqId?: string | number;
  vmProjectId?: string;
  hubProjectId?: string;
  tag?: string;
  /** Called with the upstream Exit before it is relayed to the client. */
  onExit?: (exit: { _tag: "Success"; value: unknown } | { _tag: "Failure"; cause: unknown }) => void;
  /** Called instead of failing the client's request when the VM connection is lost before the call ends. */
  onLost?: () => void;
  /** Sees each chunk's values before they are relayed to the client. */
  onValues?: (values: unknown[]) => void;
}

/**
 * A chat the Hub answered at once while its VM boots. The Hub serves the thread's placeholder until
 * the thread exists on the VM, then hands its streams over; commands for it wait on `ready`.
 */
interface PendingThreadLaunch {
  record: HubPendingLaunchRecord;
  /** The VM's shell already lists the thread (a launch resumed after a Hub restart): don't send it again. */
  seenOnVm: boolean;
  /** Set when the chat is archived or deleted while booting: the VM is destroyed once it exists. */
  cancelled: boolean;
  /** Settles when the thread exists on its VM; rejects when the launch fails or is cancelled. */
  ready: Promise<HubSandboxRecord>;
  resolveReady: (sb: HubSandboxRecord) => void;
  rejectReady: (err: Error) => void;
}

/** A thread stream the Hub serves itself while the thread's VM is booting, asleep or waking. */
interface LocalThreadSub {
  ws: ServerWebSocket<HubWsData>;
  reqId: string | number;
  payload: unknown;
  headers: unknown;
  /** False when the Hub sent only `synchronized` (the client keeps its own cached copy). */
  servedSnapshot: boolean;
}

/** Commands that close a chat; for a chat still booting (or whose VM failed to start) they cancel the launch. */
const CLOSING_COMMANDS = new Set(["thread.archive", "thread.delete", "thread.settle", "thread.auto-settle"]);

/** Boat refuses a resume while its stop is still snapshotting the VM. */
const isSandboxStoppingError = (err: unknown): boolean =>
  (err instanceof Error ? err.message : String(err)).includes("sandbox_stopping");

/** Commands that only record what the user did; answered at once and sent once the VM is up. */
const BOOKKEEPING_COMMANDS = new Set([
  "thread.visit",
  "thread.mark-unread",
  "thread.pin",
  "thread.unpin",
  "thread.pin.reorder",
  "thread.active.reorder",
  "thread.tag.set",
  "thread.snooze",
  "thread.unsnooze",
]);

/**
 * Commands on T3's queued runs (edit, remove, "Send now", reorder, resume, promote to steer). For a
 * chat whose messages the Hub holds while its VM wakes, the Hub applies them to the held messages.
 */
const QUEUED_RUN_COMMANDS = new Set([
  "queued-run.edit",
  "queued-run.cancel",
  "queued-run.start",
  "queued-run.reorder",
  "queue.resume",
  "queued-message.promote-to-steer",
]);

/** How sending one held message to its up VM ended. */
type HeldSendOutcome = { ok: true; bridge: HubVmBridge } | { ok: false; closed: boolean; reason: string };

/** Commands that send the user's message (a new turn, or a follow-up queued behind one). */
const TURN_COMMANDS = new Set(["message.dispatch", "thread.turn.start"]);

const HOP_BY_HOP = new Set([
  "connection",
  "keep-alive",
  "proxy-authenticate",
  "proxy-authorization",
  "te",
  "trailer",
  "transfer-encoding",
  "upgrade",
  "host",
]);
const STRIP_RESPONSE_HEADERS = new Set([...HOP_BY_HOP, "content-encoding", "content-length"]);

const THREAD_ROUTED_PREFIXES = ["terminal."];
const THREAD_ROUTED_METHODS = new Set([
  "orchestration.subscribeThread",
  "orchestration.getThreadProjection",
  "orchestration.getTurnDiff",
  "orchestration.getFullThreadDiff",
  "orchestration.getTurnItem",
  "orchestration.stopWorkflow",
  "orchestration.forceStopThread",
  "orchestration.subscribeCommandOutput",
  "orchestration.searchThread",
  "orchestration.searchThreadStream",
  "orchestration.getThreadFamily",
  "orchestration.getWorktreeThreadIds",
  "orchestration.getWorkflowScript",
]);

const WORKSPACE_ROUTED_PREFIXES = ["vcs.", "git.", "projects.", "review."];

/**
 * Event streams every chat VM publishes for its own chats only: the Hub merges them from every open
 * VM. Preview events carry their `threadId` and that VM's `serverEpoch`, and the app keeps both per chat.
 */
const FANOUT_SUBSCRIPTIONS = new Set(["subscribePreviewEvents"]);

/** Sign-out RPCs (`{ instanceId }` payload); a successful one forgets the stored provider session. */
const PROVIDER_LOGOUT_METHODS = new Set(["provider.auth.logout", "server.logoutAcpRegistry"]);

/**
 * Provider setup streams the Settings → Providers panel opens on every visit. With no VM running
 * the Hub answers them with an idle snapshot; a VM bridge that opens later takes them over.
 */
const PROVIDER_SETUP_STREAMS = new Set(["provider.install.subscribe", "provider.auth.subscribe"]);
/** Provider setup commands whose error union is `ProviderSetupError | EnvironmentAuthorizationError`. */
const PROVIDER_SETUP_COMMANDS = new Set([
  "provider.auth.start",
  "provider.auth.respond",
  "provider.auth.complete",
  "provider.auth.cancel",
  "provider.auth.removeMethod",
  "provider.auth.logout",
  "provider.install.start",
  "provider.install.cancel",
  "provider.install.remove",
]);
const NO_VM_PROVIDER_SETUP_DETAIL =
  "Provider setup runs inside a Boat chat VM, and none is running. Start a thread on Boat, then try again.";

const KEEP_OPEN_SUBSCRIPTIONS = new Set([
  "scheduledTasks.subscribe",
  "subscribeDeviceState",
  "subscribeDiscoveredLocalServers",
  "subscribeResourceTelemetry",
  "pullRequests.subscribeRefreshes",
]);

interface WorktreeSetupStageState {
  id: "fetch" | "checkout" | "submodules" | "setup-script" | "agent";
  status: "pending" | "running" | "done" | "skipped" | "warning" | "failed";
  startedAt: string | null;
  endedAt: string | null;
  percent: number | null;
  detail: string | null;
  tail: string[];
}

interface WorktreeSetupSnapshotState {
  threadId: string;
  phase: "running" | "done" | "failed" | "cancelled";
  startedAt: string;
  endedAt: string | null;
  branch: string | null;
  baseRef: string | null;
  worktreePath: string | null;
  setupScript: null;
  stages: WorktreeSetupStageState[];
  error: string | null;
  sequence: number;
}

interface ProjectCloneSnapshotState {
  projectId: string;
  remoteUrl: string;
  destinationPath: string;
  repository: null;
  phase: "running" | "done" | "failed" | "cancelled";
  stage: "connecting" | "counting" | "receiving" | "resolving" | "checkout";
  percent: number | null;
  detail: string | null;
  error: string | null;
  startedAt: string;
  endedAt: string | null;
  sequence: number;
}

/** One background bake behind a clone snapshot; only the run in `projectCloneRuns` may write its snapshot. */
interface ProjectCloneRun {
  projectKey: string;
  /** Aborting it cancels the bake (see `LifecycleManager.bake`'s `signal`). */
  controller: AbortController;
  ticker: ReturnType<typeof setInterval> | null;
  step: BakeStep | null;
  stepStartedAt: number;
  stage: ProjectCloneSnapshotState["stage"];
  percent: number;
}

/**
 * Persistent WebSocket bridge from the Hub to a single live Boat VM's `t3 serve`.
 * - Subscribes to `orchestration.subscribeShell` and pushes merged deltas to the Hub.
 * - Multiplexes arbitrary unary and streaming RPC requests from any connected T3 client.
 * - Rewrites `vmProjectId <-> hubProjectId` transparently on every frame.
 */
class HubVmBridge {
  private ws: WebSocket | null = null;
  private closed = false;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private pingTimer: ReturnType<typeof setInterval> | null = null;
  private reqCounter = 0;
  private readonly pending = new Map<string, PendingUpstreamCall>();
  private readonly openWaiters: Array<{ resolve: () => void; reject: (err: Error) => void }> = [];
  private readonly shellReqId = "hub-shell";
  /** Persistent `subscribeServerConfig` stream: the VM publishes corrected provider status after boot on it. */
  private readonly configReqId = "hub-config";
  /** Latest `providerStatuses` list seen on the current connection; overrides the (possibly stale) boot snapshot. */
  private latestProviders: unknown[] | null = null;

  constructor(
    public sandbox: HubSandboxRecord,
    private readonly onShellItems: (sandboxId: string, items: unknown[]) => void,
    private readonly onUrlTokenIssued: (sandboxId: string, token: string) => void,
    private readonly onTemplatesHarvested: (
      sandbox: HubSandboxRecord,
      templates: { serverConfig?: Record<string, unknown>; lifecycleEvents?: unknown[]; vcsRefs?: unknown },
    ) => void,
    private readonly onProviderStatuses: (sandboxId: string, providers: unknown[]) => void = () => {},
    private readonly onOpen: (sandboxId: string) => void = () => {},
    private readonly opts: {
      /** Delay before each reconnect. */
      reconnectMs?: () => number;
      /** A connection attempt closed before it opened; `failures` counts them since the last open. */
      onConnectFailure?: (sandboxId: string, failures: number) => void;
    } = {},
  ) {}

  /** Connection attempts that closed before opening, since the last open. */
  private connectFailures = 0;

  /**
   * Points the bridge at a new endpoint for the same VM (its port was exposed again) and, unless it is
   * open, connects to it now. Callers waiting for it to open keep waiting.
   */
  retarget(sandbox: HubSandboxRecord): void {
    this.sandbox = sandbox;
    if (this.closed || this.isOpen()) return;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    const stale = this.ws;
    this.ws = null;
    try {
      stale?.close();
    } catch {
      // ignore
    }
    this.connect();
  }

  start(): void {
    this.closed = false;
    this.connect();
  }

  stop(): void {
    this.closed = true;
    if (this.reconnectTimer) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
    for (const waiter of this.openWaiters.splice(0)) {
      waiter.reject(new Error("VM bridge stopped"));
    }
    if (this.pending.has(this.configReqId)) {
      this.sendRaw({ _tag: "Interrupt", requestId: this.configReqId });
    }
    for (const [upId, call] of this.pending) {
      this.pending.delete(upId);
      if (call.resolve) {
        call.resolve({ _tag: "Failure", cause: hubDefectCause("Sandbox stopped") });
      } else if (call.onLost && call.clientWs && call.clientReqId !== undefined) {
        call.clientWs.data.upstreamRequests.delete(String(call.clientReqId));
        call.onLost();
      } else if (call.clientWs && call.clientReqId) {
        sendRpcExitFailure(call.clientWs, call.clientReqId, "Sandbox stopped");
      }
    }
    if (this.ws) {
      try {
        this.ws.close(1000, "hub bridge closed");
      } catch {
        // ignore
      }
      this.ws = null;
    }
  }

  isOpen(): boolean {
    return this.ws !== null && this.ws.readyState === WebSocket.OPEN;
  }

  waitUntilOpen(timeoutMs = 20_000): Promise<void> {
    if (this.isOpen()) return Promise.resolve();
    if (this.closed) return Promise.reject(new Error("VM bridge closed"));
    return new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        const idx = this.openWaiters.findIndex((w) => w.resolve === wrappedResolve);
        if (idx >= 0) this.openWaiters.splice(idx, 1);
        reject(new Error(`Timed out connecting to Boat VM ${this.sandbox.sandboxId}`));
      }, timeoutMs);
      const wrappedResolve = () => {
        clearTimeout(timer);
        resolve();
      };
      const wrappedReject = (err: Error) => {
        clearTimeout(timer);
        reject(err);
      };
      this.openWaiters.push({ resolve: wrappedResolve, reject: wrappedReject });
    });
  }

  private connect(): void {
    if (this.closed || this.sandbox.phase !== "running") return;
    const wsBase = this.sandbox.upstreamUrl.replace(/^https:\/\//, "wss://").replace(/^http:\/\//, "ws://");
    const targetUrl = `${wsBase}/ws?orchestrationProtocol=2`;

    const ws = new WebSocket(targetUrl, {
      headers: { ...(this.sandbox.upstreamHeaders ?? {}), authorization: `Bearer ${this.sandbox.upstreamToken}` },
    } as unknown as string[]);
    this.ws = ws;

    let opened = false;
    ws.addEventListener("open", () => {
      if (this.ws !== ws) return;
      opened = true;
      this.connectFailures = 0;
      for (const waiter of this.openWaiters.splice(0)) {
        waiter.resolve();
      }

      // Subscribe to this VM's orchestration shell stream
      this.pending.set(this.shellReqId, {
        onChunk: (values) => {
          this.sendRaw({ _tag: "Ack", requestId: this.shellReqId });
          this.onShellItems(this.sandbox.sandboxId, values);
        },
      });
      this.sendRaw({
        _tag: "Request",
        id: this.shellReqId,
        tag: "orchestration.subscribeShell",
        payload: {},
        headers: [],
      });

      // Keep upstream connection warm
      if (this.pingTimer) clearInterval(this.pingTimer);
      this.pingTimer = setInterval(() => {
        if (this.isOpen()) this.sendRaw({ _tag: "Ping" });
      }, 25_000);

      // Follow this VM's ServerConfig stream for the life of the connection, and harvest
      // real ServerConfig / lifecycle / vcsRefs in background from its first snapshot.
      const firstConfig = this.subscribeServerConfig();
      void this.harvestTemplates(ws, firstConfig);

      this.onOpen(this.sandbox.sandboxId);
    });

    ws.addEventListener("message", (ev) => {
      if (this.ws !== ws || typeof ev.data !== "string") return;
      for (const frame of decodeRpcFrames<RpcServerFrame>(ev.data)) {
        this.handleServerFrame(frame);
      }
    });

    ws.addEventListener("close", () => {
      if (this.ws !== ws) return;
      this.ws = null;
      if (this.pingTimer) {
        clearInterval(this.pingTimer);
        this.pingTimer = null;
      }
      // Fail any in-flight calls on disconnect
      for (const [upId, call] of this.pending) {
        this.pending.delete(upId);
        if (upId === this.shellReqId) continue;
        if (upId === this.configReqId) {
          // Settle a still-waiting first-snapshot promise; reconnect re-subscribes
          call.resolve?.({ _tag: "Failure", cause: hubDefectCause("Upstream VM disconnected") });
          continue;
        }
        if (call.resolve) {
          call.resolve({ _tag: "Failure", cause: hubDefectCause("Upstream VM disconnected") });
        } else if (call.onLost && call.clientWs && call.clientReqId !== undefined) {
          call.clientWs.data.upstreamRequests.delete(String(call.clientReqId));
          call.onLost();
        } else if (call.clientWs && call.clientReqId) {
          sendRpcExitFailure(call.clientWs, call.clientReqId, "Upstream VM disconnected");
        }
      }
      if (!this.closed && this.sandbox.phase === "running") {
        this.reconnectTimer = setTimeout(() => this.connect(), this.opts.reconnectMs?.() ?? 2_000);
        if (!opened) this.opts.onConnectFailure?.(this.sandbox.sandboxId, ++this.connectFailures);
      }
    });

    ws.addEventListener("error", () => {
      // close handler follows
    });
  }

  /**
   * Opens the persistent `subscribeServerConfig` stream on the current connection. Every chunk is
   * Acked. Resolves with the first `snapshot` config, or null if none arrives within 10s or the
   * stream ends first. Later `providerStatuses` items (T3 publishes the real check result after
   * booting from its on-disk cache) go to `onProviderStatuses`.
   */
  private subscribeServerConfig(): Promise<Record<string, unknown> | null> {
    this.latestProviders = null;
    return new Promise((resolve) => {
      let settled = false;
      const settle = (cfg: Record<string, unknown> | null) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        resolve(cfg);
      };
      const timer = setTimeout(() => settle(null), 10_000);
      this.pending.set(this.configReqId, {
        onChunk: (values) => {
          this.sendRaw({ _tag: "Ack", requestId: this.configReqId });
          for (const raw of values) {
            if (!raw || typeof raw !== "object") continue;
            const item = raw as { type?: unknown; config?: unknown; payload?: unknown };
            if (item.type === "snapshot" && item.config && typeof item.config === "object") {
              const config = item.config as Record<string, unknown>;
              if (!settled) {
                settle(config);
              } else if (Array.isArray(config.providers)) {
                this.handleProviderStatuses(config.providers);
              }
            } else if (item.type === "providerStatuses") {
              const providers = (item.payload as { providers?: unknown } | undefined)?.providers;
              if (Array.isArray(providers)) this.handleProviderStatuses(providers);
            }
          }
        },
        // Stream ended (Exit) or bridge stopped before a snapshot arrived
        resolve: () => settle(null),
      });
      this.sendRaw({
        _tag: "Request",
        id: this.configReqId,
        tag: "subscribeServerConfig",
        payload: { workspaceSnapshotsOnDemand: true },
        headers: [],
      });
    });
  }

  private handleProviderStatuses(providers: unknown[]): void {
    this.latestProviders = providers;
    this.onProviderStatuses(this.sandbox.sandboxId, providers);
  }

  private async harvestTemplates(
    ws: WebSocket,
    firstConfig: Promise<Record<string, unknown> | null>,
  ): Promise<void> {
    try {
      const templates: { serverConfig?: Record<string, unknown>; lifecycleEvents?: unknown[]; vcsRefs?: unknown } = {};
      const snapshot = await firstConfig;
      if (this.ws !== ws) return; // reconnected meanwhile; the new connection harvests again
      if (snapshot) {
        templates.serverConfig = snapshot;
      } else {
        const cfg = await this.callUnary("server.getConfig", {});
        if (cfg._tag === "Success" && cfg.value && typeof cfg.value === "object") {
          templates.serverConfig = cfg.value as Record<string, unknown>;
        }
      }
      // Capture first lifecycle event chunk
      const lifecycle = await this.captureFirstChunk("subscribeServerLifecycle", {});
      if (lifecycle && lifecycle.length > 0) {
        templates.lifecycleEvents = lifecycle;
      }
      if (this.ws !== ws) return;
      // A live status published while harvesting is newer than the boot snapshot
      if (templates.serverConfig && this.latestProviders) {
        templates.serverConfig = { ...templates.serverConfig, providers: this.latestProviders };
      }
      this.onTemplatesHarvested(this.sandbox, templates);
    } catch {
      // non-fatal background harvest
    }
  }

  private captureFirstChunk(tag: string, payload: unknown): Promise<unknown[] | null> {
    return new Promise((resolve) => {
      if (!this.isOpen()) return resolve(null);
      const upReqId = `hub-cap-${++this.reqCounter}`;
      const timer = setTimeout(() => {
        this.pending.delete(upReqId);
        this.sendRaw({ _tag: "Interrupt", requestId: upReqId });
        resolve(null);
      }, 10_000);
      this.pending.set(upReqId, {
        onChunk: (values) => {
          clearTimeout(timer);
          this.pending.delete(upReqId);
          this.sendRaw({ _tag: "Interrupt", requestId: upReqId });
          resolve(values);
        },
        resolve: () => {
          clearTimeout(timer);
          resolve(null);
        },
      });
      this.sendRaw({ _tag: "Request", id: upReqId, tag, payload, headers: [] });
    });
  }

  /**
   * The VM's thread rows as it lists them now (delegated children included), from a one-off
   * `orchestration.subscribeShell`; null when no complete snapshot arrives in time. Only a full
   * snapshot counts: neither the one that only resolves repository identity nor a trimmed one.
   */
  readShellThreads(timeoutMs: number): Promise<Array<Record<string, unknown>> | null> {
    return new Promise((resolve) => {
      if (!this.isOpen()) return resolve(null);
      const upReqId = `hub-shell-read-${++this.reqCounter}`;
      const finish = (rows: Array<Record<string, unknown>> | null) => {
        clearTimeout(timer);
        if (this.pending.delete(upReqId)) this.sendRaw({ _tag: "Interrupt", requestId: upReqId });
        resolve(rows);
      };
      const timer = setTimeout(() => finish(null), timeoutMs);
      this.pending.set(upReqId, {
        onChunk: (values) => {
          for (const raw of values) {
            const item = raw as { kind?: unknown; snapshot?: { threads?: unknown } } | null;
            if (!item || item.kind !== "snapshot" || !item.snapshot || typeof item.snapshot !== "object") continue;
            if ("resolvedRepositoryIdentityRoots" in item || "olderSettled" in item.snapshot) continue;
            const threads = item.snapshot.threads;
            return finish(Array.isArray(threads) ? (threads.filter((t) => t && typeof t === "object") as Array<Record<string, unknown>>) : null);
          }
        },
        resolve: () => finish(null),
      });
      this.sendRaw({ _tag: "Request", id: upReqId, tag: "orchestration.subscribeShell", payload: {}, headers: [] });
    });
  }

  callUnary(
    tag: string,
    payload: unknown,
    timeoutMs = 60_000,
  ): Promise<{ _tag: "Success"; value: unknown } | { _tag: "Failure"; cause: unknown }> {
    return new Promise((resolve) => {
      if (!this.isOpen()) {
        return resolve({ _tag: "Failure", cause: hubDefectCause("VM not connected") });
      }
      const upReqId = `hub-u-${++this.reqCounter}`;
      const timer = setTimeout(() => {
        this.pending.delete(upReqId);
        this.sendRaw({ _tag: "Interrupt", requestId: upReqId });
        resolve({ _tag: "Failure", cause: hubDefectCause(`${tag} timed out`) });
      }, timeoutMs);
      this.pending.set(upReqId, {
        tag,
        resolve: (exit) => {
          clearTimeout(timer);
          resolve(exit);
        },
      });
      this.sendRaw({ _tag: "Request", id: upReqId, tag, payload, headers: [] });
    });
  }

  forwardToClient(
    clientWs: ServerWebSocket<HubWsData>,
    clientReqId: string | number,
    tag: string,
    payload: unknown,
    headers: unknown = [],
    onExit?: PendingUpstreamCall["onExit"],
    onLost?: PendingUpstreamCall["onLost"],
    onValues?: PendingUpstreamCall["onValues"],
  ): string {
    const upReqId = `hub-f-${++this.reqCounter}`;
    const rewrittenPayload = rewriteProjectIds(payload, this.sandbox.hubProjectId, this.sandbox.vmProjectId);
    this.pending.set(upReqId, {
      clientWs,
      clientReqId,
      vmProjectId: this.sandbox.vmProjectId,
      hubProjectId: this.sandbox.hubProjectId,
      tag,
      onExit,
      onLost,
      onValues,
    });
    clientWs.data.upstreamRequests.set(String(clientReqId), { sandboxId: this.sandbox.sandboxId, upReqId });
    this.sendRaw({ _tag: "Request", id: upReqId, tag, payload: rewrittenPayload, headers });
    return upReqId;
  }

  sendAck(upReqId: string): void {
    this.sendRaw({ _tag: "Ack", requestId: upReqId });
  }

  sendInterrupt(upReqId: string): void {
    this.pending.delete(upReqId);
    this.sendRaw({ _tag: "Interrupt", requestId: upReqId });
  }

  /**
   * Opens a stream the Hub consumes itself: each chunk is acked here, then handed to `onValues`.
   * `onEnd` runs once when the VM ends it or the connection goes away (not after `sendInterrupt`).
   */
  openStream(tag: string, payload: unknown, onValues: (values: unknown[]) => void, onEnd: () => void): string {
    const upReqId = `hub-s-${++this.reqCounter}`;
    this.pending.set(upReqId, {
      tag,
      onChunk: (values) => {
        this.sendRaw({ _tag: "Ack", requestId: upReqId });
        onValues(values);
      },
      resolve: () => onEnd(),
    });
    this.sendRaw({ _tag: "Request", id: upReqId, tag, payload, headers: [] });
    return upReqId;
  }

  private sendRaw(frame: Record<string, unknown>): void {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      try {
        this.ws.send(JSON.stringify(frame));
      } catch {
        // ignore send errors on closing socket
      }
    }
  }

  private handleServerFrame(frame: RpcServerFrame): void {
    if (frame._tag === "Ping") {
      this.sendRaw({ _tag: "Pong" });
      return;
    }
    if (frame._tag === "Pong") return;

    const reqId = frame.requestId !== undefined ? String(frame.requestId) : undefined;
    if (!reqId) return;
    const call = this.pending.get(reqId);
    if (!call) return;

    if (frame._tag === "Chunk" && Array.isArray(frame.values)) {
      if (call.onChunk) {
        call.onChunk(frame.values);
        return;
      }
      if (call.onValues) {
        try {
          call.onValues(frame.values);
        } catch (err) {
          console.warn("[hub] upstream chunk hook failed:", err instanceof Error ? err.message : err);
        }
      }
      if (call.clientWs && call.clientReqId) {
        const rewritten =
          call.vmProjectId && call.hubProjectId
            ? rewriteProjectIds(frame.values, call.vmProjectId, call.hubProjectId)
            : frame.values;
        sendRpcFrame(call.clientWs, { _tag: "Chunk", requestId: call.clientReqId, values: rewritten });
      }
      return;
    }

    if (frame._tag === "Exit" && frame.exit) {
      this.pending.delete(reqId);
      if (call.resolve) {
        call.resolve(frame.exit);
        return;
      }
      if (call.onExit) {
        try {
          call.onExit(frame.exit);
        } catch (err) {
          console.warn("[hub] upstream exit hook failed:", err instanceof Error ? err.message : err);
        }
      }
      if (call.clientWs && call.clientReqId !== undefined) {
        call.clientWs.data.upstreamRequests.delete(String(call.clientReqId));
        let exit: { _tag: "Success"; value: unknown } | { _tag: "Failure"; cause: unknown } = frame.exit;
        if (exit._tag === "Success") {
          // Track asset/upload URL tokens issued by this VM so HTTP GET /api/assets & POST /api/attachments route back to it
          this.inspectIssuedTokens(call.tag, exit.value);
          if (call.vmProjectId && call.hubProjectId) {
            exit = {
              _tag: "Success",
              value: rewriteProjectIds(exit.value, call.vmProjectId, call.hubProjectId),
            };
          }
        }
        sendRpcFrame(call.clientWs, { _tag: "Exit", requestId: call.clientReqId, exit });
      }
    }
  }

  private inspectIssuedTokens(tag: string | undefined, value: unknown): void {
    for (const token of issuedUrlTokens(tag, value)) this.onUrlTokenIssued(this.sandbox.sandboxId, token);
  }
}

/** URL tokens in an upload or asset URL a VM issued, so `/api/assets/<token>` and uploads route back to it. */
export function issuedUrlTokens(tag: string | undefined, value: unknown): string[] {
  if (!value || typeof value !== "object") return [];
  const obj = value as Record<string, unknown>;
  const tokens: string[] = [];
  const urlStr =
    (typeof obj.relativeUrl === "string" && obj.relativeUrl) ||
    (typeof obj.uploadUrl === "string" && obj.uploadUrl) ||
    (typeof obj.url === "string" && obj.url) ||
    null;
  const m = urlStr ? /\/api\/(?:attachments\/upload|assets)\/([^/?#]+)/.exec(urlStr) : null;
  if (m?.[1]) tokens.push(m[1]);
  if (tag === "assets.createUrl" && typeof obj.token === "string") tokens.push(obj.token);
  return tokens;
}

/**
 * Single-Environment Hub Multiplexer (`https://boat.<domain>`):
 * Presents ONE T3 Code Environment containing all configured projects and dynamically spawns
 * 1 fresh, isolated Boat VM per chat thread (unlimited parallel sandboxes behind 1 Environment!).
 * Destroys each VM when its chat is archived or deleted; parks it (stopped, kept in the sidebar) when settled.
 */
/** What a sleeping chat shows about its VM's wake; `error` is the redacted failure reason. */
type WakeStatus = { phase: "waking" } | { phase: "failed"; error: string; retryAfter: string | null };

/** A wake that failed; its message is already redacted and safe to send to a client. */
class HubWakeFailedError extends Error {
  override name = "HubWakeFailedError";
}

/** A parked VM that cannot wake because the Hub is at `maxSandboxes`; no wake was started. */
class HubParkedCapacityError extends Error {
  override name = "HubParkedCapacityError";
}

const HOUR_MS = 3600_000;
const DAY_MS = 24 * HOUR_MS;
/** Default time a parked VM is kept before retiring its Boat sandbox and marking its chat read only. */
const DEFAULT_PARKED_TTL_MS = DEFAULT_PARKED_TTL_HOURS * HOUR_MS;

function formatParkedDuration(ms: number): string {
  if (ms >= DAY_MS && ms % DAY_MS === 0) {
    const days = ms / DAY_MS;
    return `${days} ${days === 1 ? "day" : "days"}`;
  }
  if (ms >= HOUR_MS) {
    const hours = ms / HOUR_MS;
    const rounded = Math.round(hours * 10) / 10;
    return `${rounded} ${rounded === 1 ? "hour" : "hours"}`;
  }
  const mins = Math.max(1, Math.round(ms / 60_000));
  return `${mins} ${mins === 1 ? "minute" : "minutes"}`;
}

function expiredNoticeFor(
  record: Pick<HubExpiredThreadRecord, "reason" | "ttlHours"> | undefined,
  fallbackTtlMs: number,
): string {
  const tail = "so the chat is read only. Its history stays here; start a new chat to continue the work.";
  switch (record?.reason) {
    case "parked-limit":
      return `This chat's parked VM was retired to stay within the parked VM limit, ${tail}`;
    case "data-expired":
      return `This chat's VM disk expired in Boat, ${tail}`;
    case "gone-remotely":
      return `This chat's parked VM is no longer available, ${tail}`;
    case "parked-14-days":
      return `This chat's VM expired after 14 days settled, ${tail}`;
    default: {
      const ttlMs = typeof record?.ttlHours === "number" && record.ttlHours > 0 ? record.ttlHours * HOUR_MS : fallbackTtlMs;
      return `This chat's VM expired after ${formatParkedDuration(ttlMs)} settled, ${tail}`;
    }
  }
}

const PARKED_NOTICE =
  "This chat is settled and its VM is parked. Unsettle it or send a message to wake the VM and continue.";
const SLEEPING_RPC_DETAIL =
  "This chat's VM is asleep, so it cannot answer this. Send a message to wake it.";
const SLEEPING_NOTICE = "This chat's VM is asleep. Sending a message wakes it.";
const WAKING_NOTICE = "Waking this chat's VM. Queued messages are sent once it is up.";
const DELIVERY_FAILED_NOTICE =
  "This chat's VM did not take a queued message, so it and the ones after it were not sent. Send a message to continue.";
/** Bookkeeping commands kept per sleeping chat for its next wake; the oldest go past this many. */
const MAX_HELD_BOOKKEEPING = 50;
const PARKED_RPC_DETAIL =
  "This chat is settled and its VM is parked, so it cannot answer this. Unsettle the chat or send a message to wake it.";
const IDLE_SLEEP_REASON = "Paused after inactivity (idle timeout)";
const SETTLED_PARK_SLEEP_REASON = "Settled (all chats settled; VM parked)";
const MCP_SETTLED_PARK_SLEEP_REASON = "Settled via MCP (VM parked)";

function parkSleepReason(request: HubParkRequest): string {
  return request.trigger.startsWith("MCP t3_thread_organize") ? MCP_SETTLED_PARK_SLEEP_REASON : SETTLED_PARK_SLEEP_REASON;
}

/** A provider entry the client accepts before any VM has reported real provider statuses. */
export function fallbackProvider(driver: string, models: { slug: string; name: string }[]): Record<string, unknown> {
  return {
    instanceId: driver,
    driver,
    enabled: true,
    installed: true,
    version: null,
    status: "ready",
    auth: { status: "authenticated" },
    checkedAt: new Date().toISOString(),
    models: models.map((m) => ({ ...m, isCustom: false, capabilities: null })),
    slashCommands: [],
    skills: [],
  };
}

export class HubServer {
  private readonly auth = new SlotAuth();
  private readonly bridges = new Map<string, HubVmBridge>();
  private readonly clients = new Set<ServerWebSocket<HubWsData>>();
  private readonly threadToSandbox = new Map<string, string>();
  private readonly worktreeToSandbox = new Map<string, string>();
  /** Each active chat's sidebar row; stored on disk (`shellStore`) while the chat has a sandbox. */
  private readonly threadShells = new Map<string, Record<string, unknown>>();
  /** Each VM's latest provider report; keeps a less informed VM from erasing another's confirmed status. */
  private readonly providerBook = new ProviderStatusBook();
  /** The VM each client's provider setup flow runs on, per instance. */
  private readonly providerSetupRouter = new ProviderSetupRouter();
  /** Provider setup streams forwarded per client socket, so a flow that moves VM takes them along. */
  private readonly providerStreams = new WeakMap<
    ServerWebSocket<HubWsData>,
    Map<string, { rawId: string | number; tag: string; payload: unknown; headers: unknown; instanceId: string }>
  >();
  /** `${sandboxId}\0${instanceId}\0${flowId}` of sign-ins already captured. */
  private readonly capturedSignIns = new Set<string>();
  private readonly shellStore: HubShellStore;
  private readonly inFlightSpawns = new Map<string, Promise<HubSandboxRecord>>();
  private readonly inFlightWakes = new Map<string, Promise<HubSandboxRecord>>();
  /** Wakes accepted but not yet resuming (waiting for capacity or an in-flight sleep): later callers join them. */
  private readonly startingWakes = new Map<string, Promise<HubSandboxRecord>>();
  private readonly inFlightSleeps = new Map<string, Promise<void>>();
  private readonly inFlightUpsizes = new Map<string, Promise<UpsizeResult>>();
  /**
   * Upsizes under way, by sandbox. `continueThreadIds`: the chats the Hub will continue once the VM is
   * up (served `preparing` meanwhile); one leaves when its continue was sent, refused or stopped.
   */
  private readonly upsizeProgress = new Map<
    string,
    { fromSize: string; toSize: string; trigger: string; continueThreadIds: Set<string> }
  >();
  /** Chats whose upsize continue is being sent: a Stop then goes to the VM (the continue may already run). */
  private readonly upsizeContinuesInFlight = new Set<string>();
  private readonly wakeListeners = new Set<HubWakeListener>();
  /** Pause retries for VMs a failed wake left running. */
  private readonly pauseRetries = new Map<string, ReturnType<typeof setTimeout>>();
  /** First cooldown after a failed wake; doubles per consecutive failure up to `wakeBackoffMaxMs`. */
  wakeBackoffBaseMs = 30_000;
  wakeBackoffMaxMs = 15 * 60_000;
  pauseRetryMs = 60_000;
  /** How long a leftover `klav-forward` gets after TERM before KILL. */
  forwarderTermTimeoutSecs = 10;
  /** How long a woken VM's bridge may take to open. */
  wakeBridgeTimeoutMs = 20_000;
  /** Poll interval while a stopped VM is still `stopping` (Boat's `stop` returns before its snapshot ends). */
  stopSettlePollMs = 1_000;
  /** How long a resize or wake waits for a `stopping`/`archiving` VM to reach `stopped` before giving up (the REST API's archive took up to 2m38s). */
  stopSettleTimeoutMs = 600_000;
  /** How long archive or delete waits for a VM's bridge before treating the VM as unreachable. */
  closeBridgeTimeoutMs = 8_000;
  /** Delay between a VM bridge's reconnect attempts. */
  bridgeReconnectMs = 2_000;
  /**
   * Resends of a held message the VM could not be reached for (bridge down, timeout), with the same
   * `commandId`: T3 keeps a receipt per `commandId`, so a command it already took is never run twice.
   */
  heldTurnSendRetries = 2;
  /** Wait before the first resend of a held message; the next waits twice as long. */
  heldTurnRetryMs = 1_000;
  /** Failed connects in a row (since the last open) after which the Hub re-exposes the VM's T3 port. */
  relayRepairAfterFailures = 3;
  /** At most one automatic relay repair per VM in this window. */
  relayRepairBackoffMs = 60_000;
  /** How long one relay repair (Boat state check + re-expose) may take. */
  relayRepairTimeoutMs = 20_000;
  /** Relay repairs under way, by sandbox id. */
  private readonly relayRepairs = new Map<string, Promise<boolean>>();
  /** When each VM's last relay repair started, by sandbox id. */
  private readonly lastRelayRepairAt = new Map<string, number>();
  /** How long a parked VM is kept before its chat becomes read only (configured via `boat.parkedTtlHours`). */
  parkedTtlMs = DEFAULT_PARKED_TTL_MS;
  /** Max parked VMs kept stopped in Boat (0 = no count cap; configured via `hub.maxParkedSandboxes`). */
  maxParkedSandboxes = DEFAULT_MAX_PARKED_SANDBOXES;
  /** Auto-archive unpinned idle-sleeping sandboxes after this many ms (0 = disabled; `hub.autoArchiveAfterHours`). */
  autoArchiveAfterMs = 0;
  /** When true, auto-archive oldest unpinned sleeping sandbox(es) when hitting `hub.maxSandboxes` (`hub.autoArchiveOnLimit`). */
  autoArchiveOnLimit = false;
  /** After a parked VM wakes, `all-archived` does not park it again for this long (its watchdog's stale grace). */
  unparkHoldMs = 120_000;
  /** Parks that found a chat with no cached history; the park is retried this many times before going ahead. */
  parkCacheRetries = 5;
  /** How long a park waits for the VM to list its chats (the check before the stop). */
  parkCheckTimeoutMs = 5_000;
  /** Sleeping VMs whose chats were all closed without a wake: deleted after `boat.archiveGraceSecs` (by sandbox id). */
  private readonly asleepDeleteTimers = new Map<string, ReturnType<typeof setTimeout>>();
  /** Deliveries of a VM's queued commands (`deliverQueuedCommands`), by sandbox id. */
  private readonly queuedDeliveries = new Map<string, Promise<void>>();
  /** How long MCP `t3_thread_send` waits for a VM's `orchestration.dispatchCommand` before checking/retrying. */
  mcpDispatchTimeoutMs = DEFAULT_DISPATCH_TIMEOUT_MS;
  private readonly parkCacheMisses = new Map<string, number>();
  /** When each parked VM last woke, by sandbox id (see `unparkHoldMs`). */
  private readonly unparkedAt = new Map<string, number>();
  private parkedSweepTimer: ReturnType<typeof setInterval> | null = null;
  /** Observational VM health log (`[vm-health]`): classifies heartbeat facts, never acts on them. Memory only. */
  private readonly vmHealth: VmHealthMonitor;
  private vmHealthTimer: ReturnType<typeof setInterval> | null = null;
  /** Chats answered before their VM was ready (booting or failed), by thread id. */
  private readonly pendingThreads = new Map<string, PendingThreadLaunch>();
  /** Bookkeeping commands (visit, pin, tag...) for chats whose VM is asleep, sent when it next wakes; by thread id. */
  private readonly heldBookkeeping = new Map<string, Record<string, unknown>[]>();
  /** Messages sent to a chat whose VM is asleep or waking, shown as queued and sent once it is up; by thread id. */
  private readonly heldTurns = new Map<string, HubHeldTurnsRecord>();
  /** Chats whose held messages are being delivered (the VM's wake, then each message in order). */
  private readonly heldTurnRunners = new Set<string>();
  /** The held message each chat is sending to its VM right now (its run id), by thread id. */
  private readonly heldTurnInFlight = new Map<string, string>();
  /** Thread streams the Hub serves while the thread's VM is not up, by thread id. */
  private readonly localThreadSubs = new Map<string, LocalThreadSub[]>();
  /** A sleeping VM being woken, or whose last wake failed (with the reason), by sandbox id. */
  private readonly wakeStatus = new Map<string, WakeStatus>();
  /** Each thread's projection, read from its VM before the VM went to sleep (also on disk). */
  private readonly projectionCache = new Map<string, Record<string, unknown>>();
  /** What each sleeping chat's panels showed when its VM went to sleep: git status, diff, refs, attachments. */
  private readonly readStore: ThreadReadStore;
  /** The read-only requests each chat's app made while its VM was up, re-asked at every sleep; by thread id, then key. */
  private readonly recordedReads = new Map<string, Map<string, { tag: string; payload: Record<string, unknown> }>>();
  /** Asset URL tokens the Hub signed for a sleeping chat's cached attachment. */
  private readonly cachedAssetTokens = new Map<string, { threadId: string; attachmentId: string; expiresAt: number }>();
  /** Cache entries already logged as skipped (over a cap), so each is logged once. */
  private readonly loggedCacheSkips = new Set<string>();
  /** How long caching a VM's chats before it sleeps may take, all chats and reads together. */
  sleepCacheTimeoutMs = 10_000;
  /** Largest cached answer of one read (bytes of JSON); a bigger one is not cached. */
  maxCachedReadBytes = DEFAULT_MAX_CACHED_READ_BYTES;
  /** Attachment bytes cached per chat; attachments past this are not cached. */
  maxCachedAssetBytes = DEFAULT_MAX_CACHED_ASSET_BYTES;
  private readonly urlTokenToSandbox = new Map<string, string>();
  /** Preview streams and device-hub sockets, piped to the VM that runs the chat. */
  private readonly media = new HubMediaProxy((data) => this.resolveMediaTarget(data));
  /** Native T3 Desktop preview tunnel (`/api/preview/tunnel?port=<port>`), routed to the owning VM. */
  private readonly tunnel = new HubTunnelProxy(
    (clientId, port) => this.resolveTunnelCandidates(clientId, port),
    { onConnected: (clientId, port, sandboxId) => this.rememberTunnelSandbox(clientId, port, sandboxId) },
  );
  /** Most recently active running sandbox per client, used to prioritize `/api/preview/tunnel` routing. */
  private readonly lastActiveSandboxByClient = new Map<string, string>();
  /** Last VM that accepted `/api/preview/tunnel` per `${clientId}:${port}` so subsequent sockets hit it first. */
  private readonly lastTunnelSandboxByClientPort = new Map<string, string>();
  /** Agent-opened `runtime: "server"` tabs projected to T3 Desktop as native `runtime: "desktop"` webview tabs. */
  private readonly projectedDesktopTabs = new Map<string, { sandboxId: string; lastSourceUrl: string | null }>();
  /** Lazy public port gateway for desktop-proxy previews; present only in that mode. */
  readonly portGateway?: HubPortGateway;
  /** How long a media socket waits for its chat's VM to finish booting or waking. */
  mediaJoinTimeoutMs = 60_000;
  /** Client event streams merged from every open VM, per client: request key -> stream. */
  private readonly fanoutStreams = new Map<ServerWebSocket<HubWsData>, Map<string, FanoutStream>>();
  /** Merged local-server discovery streams (desktop-proxy mode only), per client: request key -> stream. */
  private readonly discoveredServersSubs = new Map<ServerWebSocket<HubWsData>, Map<string, DiscoveredServersStream>>();
  /** Single shared upstream `subscribeDiscoveredLocalServers` subscription per open sandbox. */
  private readonly discoveredServersUpstream = new Map<string, string>();
  /** Latest local-server list reported by each VM, keyed by sandbox id. */
  private readonly discoveredServersBySandbox = new Map<
    string,
    { servers: Record<string, unknown>[]; configuredUrlProbing?: true }
  >();
  /** The app's last browser-profile report, replayed to each VM whose bridge opens. */
  private lastPreviewProfiles: unknown = undefined;
  private readonly stagedAttachments = new Map<string, StagedAttachment>();
  private readonly stagedUploadTokens = new Map<string, string>(); // uploadToken -> attachmentId
  /** Asset URL tokens the Hub signed for a staged upload (the client checks an upload before sending) -> attachment id. */
  private readonly stagedAssetTokens = new Map<string, string>();
  /**
   * Staged uploads a chat answered before its VM is up still has to send. The app deletes its uploads
   * right after a send succeeds, which for such a chat is before the Hub replays them into the VM.
   */
  private readonly pinnedStagedAttachments = new Set<string>();
  /** The bytes of pinned staged uploads, kept on disk while a waiting message refers to them (see `pruneStagedCopies`). */
  private readonly stagedStore: HubStagedAttachmentStore;
  /** Attachment ids a VM issued when the Hub replayed a staged upload into it -> that VM. */
  private readonly attachmentToSandbox = new Map<string, string>();
  private readonly worktreeSetupSnapshots = new Map<string, WorktreeSetupSnapshotState>();
  private readonly worktreeSetupSubs = new Map<
    string,
    Set<{ ws: ServerWebSocket<HubWsData>; reqKey: string; reqId: string | number }>
  >();
  private readonly activeProjectClones = new Map<string, ProjectCloneSnapshotState>();
  /** The live bake run of each clone, by projectId. A replaced or finished run can no longer write. */
  private readonly projectCloneRuns = new Map<string, ProjectCloneRun>();
  /** Clones (by projectId) whose `projectClone.start` registered a new dynamic project that has no bake yet. */
  private readonly projectsRegisteredByClone = new Set<string>();
  /** Hub-wide, like T3's own clone tracker: a clone's `sequence` never goes back, across retries too. */
  private projectCloneSequence = 0;
  /** How often a running clone's elapsed time is refreshed in T3 (tests shorten it). */
  projectCloneTickMs = 5_000;
  private readonly destroyingSandboxes = new Set<string>();
  /** Self-update rounds queued or running, by target version: a request for one of them joins it. */
  private readonly selfUpdateRuns = new Map<string, SelfUpdateRun>();
  /** Tail of the self-update queue: rounds for different versions run one after another. */
  private selfUpdateQueue: Promise<unknown> = Promise.resolve();
  /** Bounded concurrency for background project snapshot rebakes after a self-update. */
  selfUpdateBakeConcurrency = 3;
  /** Active background project rebake wave for the latest self-update (aborted by a newer version or stop). */
  private selfUpdateBg: {
    version: string;
    controller: AbortController;
    inFlight: Set<string>;
    done: Promise<void>;
  } | null = null;
  /** `config.t3.version` at startup, before any self-update overrides it in memory. */
  private readonly initialConfigT3Version: string;
  /** Settings updates and overlay replays run one at a time, in arrival order. */
  private settingsQueue: Promise<unknown> = Promise.resolve();
  /** Overlay replay of each VM's latest connection, awaited before a spawned or woken VM is used. */
  private readonly settingsReplays = new Map<string, Promise<void>>();
  /** A VM's settings after its replay on the current connection; newer than its boot snapshot. */
  private readonly replayedSettings = new Map<string, Record<string, unknown>>();

  private readonly boat: SandboxProvider;
  private readonly mcp: HubMcpHandler;
  private readonly mcpOAuth: HubMcpOAuthHandler;
  private authAccessRevision = 0;

  constructor(
    private readonly config: SentinelConfig,
    private readonly state: StateStore,
    provider: SandboxProvider | LegacyBoatClient,
    private readonly lifecycle: LifecycleManager,
    private readonly klav?: KlavClient,
    private readonly rateLimiter?: AuthRateLimiter,
  ) {
    this.boat = asSandboxProvider(provider);
    this.vmHealth = new VmHealthMonitor({ thresholds: resolveVmHealthThresholds(config) });
    this.initialConfigT3Version = config.t3.version;
    const persistedUpdate = this.state.getHub()?.selfUpdate;
    if (
      persistedUpdate &&
      (this.config.t3.version === "latest" || persistedUpdate.fromConfigVersion === this.config.t3.version)
    ) {
      this.config.t3.version = persistedUpdate.version;
      this.config.t3.channel = persistedUpdate.channel;
    }
    this.parkedTtlMs = (config.boat.parkedTtlHours ?? DEFAULT_PARKED_TTL_HOURS) * HOUR_MS;
    this.maxParkedSandboxes = config.hub?.maxParkedSandboxes ?? DEFAULT_MAX_PARKED_SANDBOXES;
    this.autoArchiveAfterMs = (config.hub?.autoArchiveAfterHours ?? 0) * HOUR_MS;
    this.autoArchiveOnLimit = config.hub?.autoArchiveOnLimit === true;
    const previewCfg = config.hub?.preview;
    if (previewCfg?.mode === "desktop-proxy") {
      this.portGateway = new HubPortGateway({
        domain: this.config.domain,
        signingSecret: this.config.controlSecret,
        exposePort: (sandboxId, port) => this.boat.exposePort(sandboxId, port, { visibility: this.config.boat.hostVisibility }),
        isSandboxRunning: (sandboxId) => {
          const sb = this.state.getHubSandbox(sandboxId);
          return sb?.phase === "running" && !this.destroyingSandboxes.has(sandboxId) && !this.inFlightSleeps.has(sandboxId);
        },
        bootstrapHost: this.config.hub?.host,
        edgeWorkerHost: previewCfg.edgeWorkerHost,
        edgeWorkerSecret: previewCfg.edgeWorkerSecret,
      });
    }
    this.shellStore = new HubShellStore(config.stateDir, (threadId) => this.keepsStoredShell(threadId));
    this.readStore = new ThreadReadStore(config.stateDir);
    this.stagedStore = new HubStagedAttachmentStore(config.stateDir);
    this.mcp = new HubMcpHandler(
      config,
      state,
      {
        callVmUnary: async (sandboxId, tag, payload, timeoutMs) => {
          const sb = this.state.getHubSandbox(sandboxId);
          if (!sb || sb.phase !== "running") {
            return { _tag: "Failure", cause: hubDefectCause(`Sandbox ${sandboxId} is not running`) };
          }
          const bridge = await this.ensureBridgeOpen(sb);
          return bridge.callUnary(tag, payload, timeoutMs);
        },
        getThreadShell: (threadId) => {
          const row = this.threadShells.get(threadId);
          return row ? this.servedShellRow(threadId, row) : undefined;
        },
        listThreadShells: () =>
          Array.from(this.threadShells.entries()).map(([threadId, shell]) => ({
            threadId,
            shell: this.servedShellRow(threadId, shell),
            sandboxId: this.threadToSandbox.get(threadId) ?? null,
          })),
        getSandboxForThread: (threadId) => {
          const sbId = this.threadToSandbox.get(threadId);
          return sbId ? this.state.getHubSandbox(sbId) : undefined;
        },
        wakeSandbox: (sandboxId) => this.wakeHubSandbox(sandboxId),
        destroySandbox: (sandboxId, reason) => this.destroyHubSandbox(sandboxId, reason),
        sleepSandbox: (sandboxId, reason) => this.sleepHubSandbox(sandboxId, reason ? { reason } : {}),
        parkSandbox: (sandboxId, request) => this.parkHubSandbox(sandboxId, request),
        getUpsizeProgress: (sandboxId) => this.upsizeProgress.get(sandboxId),
        getVmHealth: (sandboxId) => this.vmHealthStatus(sandboxId),
        readVmThreads: async (sandboxId) => {
          const sb = this.state.getHubSandbox(sandboxId);
          if (!sb || sb.phase !== "running") return null;
          const bridge = await this.ensureBridgeOpen(sb, this.parkCheckTimeoutMs).catch(() => null);
          return bridge ? bridge.readShellThreads(this.parkCheckTimeoutMs) : null;
        },
        projectKeyFromHubId: (hubProjectId) => this.projectKeyFromHubId(hubProjectId),
        ensureHubProjectId: (projectKey) => {
          const hub = this.state.ensureHub(
            this.config.hub?.label ?? "Boat",
            Object.keys(this.state.getAllProjects(this.config)),
          );
          if (hub.projectIds[projectKey]) return hub.projectIds[projectKey];
          const id = randomUUID();
          this.state.updateHub((h) => {
            h.projectIds[projectKey] = id;
          });
          return id;
        },
        spawnSandboxForThread: (projectKey, threadId, onProgress) =>
          this.spawnSandboxForThread(projectKey, threadId, onProgress),
        ensureCapacity: () => this.ensureHubCapacityForLaunch(),
        bindThreadToSandbox: (threadId, sandboxId) => this.bindThreadToSandbox(threadId, sandboxId),
        bindWorktreeToSandbox: (worktreePath, sandboxId) => this.bindWorktreeToSandbox(worktreePath, sandboxId),
        notifyProjectAdded: (projectKey) => this.notifyProjectAdded(projectKey),
        startProjectBake: (projectKey) => {
          void this.lifecycle.bake(projectKey).catch((err) => {
            console.error(`[hub-mcp] background bake failed for "${projectKey}":`, err);
          });
        },
        dispatchTimeoutMs: () => this.mcpDispatchTimeoutMs,
        providerName: () => this.boat.name,
        anyRunningSandbox: () => this.anyRunningSandbox(),
        getCachedProjection: (threadId) => this.readProjectionCache(threadId) ?? undefined,
        getServerConfig: () => this.buildHubServerConfig(),
        buildProjectShell: (key, proj) => this.buildProjectShell(key, proj),
        nextSequence: () => this.state.nextHubSequence(),
      },
      rateLimiter,
    );
    this.mcpOAuth = new HubMcpOAuthHandler(config, state, this.auth, rateLimiter, () =>
      this.broadcastAuthAccessSnapshot(),
    );
    // What sleeping chats show follows the wake transitions: waking, then handed to the VM or why it failed
    this.onWakeTransition((e) => {
      if (e.type === "wake-start") this.onWakeStatus(e.sandboxId, { phase: "waking" });
      else if (e.type === "wake-success") this.onWakeStatus(e.sandboxId, null);
      else this.onWakeStatus(e.sandboxId, { phase: "failed", error: e.reason, retryAfter: e.retryAfter });
    });
    if (config.hub) {
      this.state.ensureHub(config.hub.label, Object.keys(this.state.getAllProjects(config)));
      this.restoreLiveSandboxes();
      // Before the launches and deliveries they resume: their messages' uploads come back first
      this.restoreStagedAttachments();
      this.restorePendingLaunches();
      this.restoreHeldTurns();
      this.restoreQueuedCommands();
      this.lifecycle.onParkedHubSandboxGone = (sandboxId) => this.expireParkedSandbox(sandboxId, "gone-remotely");
      this.lifecycle.onHubSandboxGone = (sandboxId) => this.forgetVanishedSandbox(sandboxId);
      this.lifecycle.onHubSandboxStopped = (sandboxId) => {
        // Stopped outside the Hub: no chat stays routed to the stopped VM; its wake attaches a fresh bridge
        this.bridges.get(sandboxId)?.stop();
        this.bridges.delete(sandboxId);
        this.invalidateSandboxNetworking(sandboxId);
        this.announceStoppedRuns(sandboxId);
      };
      this.lifecycle.isHubSandboxBusy = (sandboxId) => this.hubSandboxBusy(sandboxId);
    }
  }

  /** Non-null reason when the Hub is mid-spawn or mid-wake (used to defer automatic Sentinel self-updates). */
  hasInFlightActivity(): string | null {
    if (this.inFlightSpawns.size > 0) return `${this.inFlightSpawns.size} Hub VM spawn(s) in flight`;
    if (this.inFlightWakes.size > 0) return `${this.inFlightWakes.size} Hub VM wake(s) in flight`;
    if (this.destroyingSandboxes.size > 0) return `${this.destroyingSandboxes.size} Hub VM teardown(s) in flight`;
    return null;
  }

  /** Turns parked VMs past `parkedTtlMs` into read-only chats and auto-archives old idle sandboxes; runs with the reaper's period. */
  startBackgroundLoops(): void {
    if (this.parkedSweepTimer || !this.config.hub) return;
    const tick = () => {
      void this.expireParkedSandboxes().catch((e) => console.error("[hub] parked sweep failed:", e));
      void this.autoArchiveSleepingSandboxes().catch((e) => console.error("[hub] idle auto-archive sweep failed:", e));
    };
    this.parkedSweepTimer = setInterval(tick, Math.max(60, this.config.boat.reaperIntervalSecs) * 1000);
    (this.parkedSweepTimer as { unref?: () => void }).unref?.();
    setTimeout(tick, 15_000).unref?.();
    // No heartbeat arrives to report a VM whose heartbeat stopped: a sweep does
    this.vmHealthTimer = setInterval(() => this.sweepVmHealth(), 60_000);
    (this.vmHealthTimer as { unref?: () => void }).unref?.();
  }

  /** Runs the VM health sweep: `silent` VMs, reminders, forgetting VMs that left running. Never throws. */
  sweepVmHealth(nowMs = Date.now()): void {
    try {
      this.vmHealth.sweep(
        this.state.listHubSandboxes().map((sb) => this.vmHealthSandbox(sb)),
        nowMs,
        (sandboxId) => this.vmHealthBusy(sandboxId),
      );
    } catch (err) {
      console.warn(`[vm-health] sweep failed: ${redactForLog(err)}`);
    }
  }

  private vmHealthSandbox(sb: HubSandboxRecord): VmHealthSandbox {
    const upsize = resolveAutoUpsizeConfig(this.config, this.state.getAllProjects(this.config)[sb.project]);
    return {
      sandboxId: sb.sandboxId,
      project: sb.project,
      phase: sb.phase,
      size: sb.size,
      canUpsize: !!upsize && this.boat.resizable !== false && sb.size !== upsize.to && !sb.upsizedAt,
      lastHeartbeatAt: sb.lastHeartbeatAt,
    };
  }

  /** A sleep, wake, teardown or resize is under way: its heartbeat gap is expected, not `silent`. */
  private vmHealthBusy(sandboxId: string): boolean {
    return (
      this.inFlightSleeps.has(sandboxId) ||
      this.inFlightWakes.has(sandboxId) ||
      this.destroyingSandboxes.has(sandboxId) ||
      this.upsizeProgress.has(sandboxId)
    );
  }

  /** The `health` section of `sentinel_status` for a running VM (redacted commands only), or null. */
  private vmHealthStatus(sandboxId: string): Record<string, unknown> | null {
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb || sb.phase !== "running") return null;
    return this.vmHealth.status(this.vmHealthSandbox(sb), Date.now(), this.vmHealthBusy(sandboxId), (threadId) => {
      const title = this.threadShells.get(threadId)?.title;
      return typeof title === "string" ? title : null;
    });
  }

  private restoreLiveSandboxes(): void {
    for (const sb of this.state.listHubSandboxes()) {
      for (const tid of sb.threadIds) this.threadToSandbox.set(tid, sb.sandboxId);
      for (const wt of sb.worktreePaths) this.worktreeToSandbox.set(wt, sb.sandboxId);
    }
    this.restoreThreadShells();
    for (const sb of this.state.listHubSandboxes()) {
      if (sb.phase === "running") {
        this.attachBridge(sb);
      }
    }
  }

  /**
   * After a restart: every chat whose VM still exists (asleep, booting or running) keeps its sidebar
   * row until its VM reports its own. A chat with no stored row (its VM slept before the Hub kept
   * rows) gets one built from its cached projection, else from the project's defaults. Rows of
   * chats whose sandbox is gone are deleted.
   */
  private restoreThreadShells(): void {
    let restored = 0;
    let rebuilt = 0;
    for (const sb of this.state.listHubSandboxes()) {
      if (sb.phase === "destroying") continue;
      const project = this.state.getAllProjects(this.config)[sb.project];
      for (const threadId of sb.threadIds) {
        // Archived while its VM slept (the VM has not applied it yet): it stays off the active list
        if (archivedWhileAsleep(sb, threadId)) continue;
        let row = this.shellStore.load(threadId);
        if (row) {
          restored++;
        } else {
          const cached = this.readProjectionCache(threadId);
          row = restoredShellRow({
            threadId,
            hubProjectId: sb.hubProjectId,
            providerInstanceId: project?.defaultProvider ?? "claudeAgent",
            model: project?.defaultModel ?? "claude-opus-5-5",
            at: sb.sleepingSince ?? sb.lastActiveAt ?? sb.createdAt,
            projectionThread: (cached?.thread as Record<string, unknown> | undefined) ?? null,
          });
          this.shellStore.save(threadId, row);
          rebuilt++;
        }
        this.threadShells.set(threadId, row);
      }
    }
    // Read-only settled chats whose parked VM expired keep their row without a sandbox
    for (const record of Object.values(this.state.getHub()?.expiredThreads ?? {})) {
      const project = this.state.getAllProjects(this.config)[record.project];
      let row = this.shellStore.load(record.threadId);
      if (row) {
        restored++;
      } else {
        const cached = this.readProjectionCache(record.threadId);
        row = restoredShellRow({
          threadId: record.threadId,
          hubProjectId: record.hubProjectId,
          providerInstanceId: project?.defaultProvider ?? "claudeAgent",
          model: project?.defaultModel ?? "claude-opus-5-5",
          at: record.expiredAt,
          projectionThread: (cached?.thread as Record<string, unknown> | undefined) ?? null,
        });
        rebuilt++;
      }
      this.threadShells.set(record.threadId, row);
      this.shellStore.save(record.threadId, row);
    }
    for (const threadId of this.shellStore.storedThreadIds()) {
      if (!this.keepsStoredShell(threadId)) this.shellStore.remove(threadId);
    }
    if (restored + rebuilt > 0) console.log(`[hub] restored ${restored} chat row(s) from disk, rebuilt ${rebuilt} without one`);
  }

  /** A row is kept on disk only while its chat is bound to a sandbox that still exists, or is read only. */
  private keepsStoredShell(threadId: string): boolean {
    if (!this.threadShells.has(threadId)) return false;
    if (this.expiredThread(threadId)) return true;
    const sandboxId = this.threadToSandbox.get(threadId);
    const sb = sandboxId ? this.state.getHubSandbox(sandboxId) : undefined;
    return !!sb && sb.phase !== "destroying" && sb.threadIds.includes(threadId);
  }

  private setThreadShell(threadId: string, row: Record<string, unknown>): void {
    this.threadShells.set(threadId, row);
    this.shellStore.save(threadId, row);
    this.mcp.notifyThreadChanged(threadId);
  }

  private deleteThreadShell(threadId: string): void {
    this.threadShells.delete(threadId);
    this.shellStore.remove(threadId);
    this.mcp.notifyThreadChanged(threadId);
  }

  stop(): void {
    this.cancelSelfUpdateProjectBakes();
    if (this.parkedSweepTimer) clearInterval(this.parkedSweepTimer);
    this.parkedSweepTimer = null;
    if (this.vmHealthTimer) clearInterval(this.vmHealthTimer);
    this.vmHealthTimer = null;
    this.shellStore.flush();
    for (const timer of this.pauseRetries.values()) clearTimeout(timer);
    this.pauseRetries.clear();
    for (const timer of this.asleepDeleteTimers.values()) clearTimeout(timer);
    this.asleepDeleteTimers.clear();
    for (const run of this.projectCloneRuns.values()) this.stopProjectCloneTicker(run);
    for (const bridge of this.bridges.values()) {
      bridge.stop();
    }
    this.bridges.clear();
    this.media.closeAll(MEDIA_RETRY_CLOSE, "The Hub is restarting");
    this.tunnel.closeAll(1001, "The Hub is restarting");
    this.portGateway?.closeAll();
    this.lifecycle.providerSessions.stop();
  }

  /**
   * For a sign-out of a synced provider instance, returns a hook that forgets the stored session
   * once the VM confirms it. A mere `unauthenticated` status never deletes it (it can be transient).
   */
  /**
   * Answers a provider setup stream with an idle snapshot and keeps it open, so the panel shows a
   * settled state (not "Checking…" or an error) while no VM runs. A bridge that opens later takes
   * the stream over (`adoptLocalProviderStreams`).
   */
  private serveProviderStreamLocally(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    tag: string,
    payload: unknown,
  ): void {
    if (!this.clients.has(ws)) return;
    const instanceId = providerInstanceIdOf(payload);
    if (!instanceId) {
      sendRpcExitFailure(ws, reqId, `Invalid instanceId for ${tag}`);
      return;
    }
    ws.data.upstreamRequests.delete(String(reqId));
    ws.data.localStreams.set(String(reqId), { rawId: reqId, tag, payload });
    const providers = this.buildHubServerConfig().providers;
    sendRpcFrame(ws, { _tag: "Chunk", requestId: reqId, values: [idleProviderSetupState(tag, instanceId, providers)] });
  }

  /**
   * Forwards a provider setup stream to a VM, which becomes the client's VM for that instance's
   * setup. If that VM goes away, the stream moves to another open VM (chosen like a new flow), or
   * falls back to the idle snapshot when none is open.
   */
  private forwardProviderStream(
    bridge: HubVmBridge,
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    tag: string,
    payload: unknown,
    headers: unknown,
  ): void {
    const lostSandboxId = bridge.sandbox.sandboxId;
    const instanceId = providerInstanceIdOf(payload);
    if (instanceId) {
      this.providerSetupRouter.bind(ws.data.clientId, instanceId, lostSandboxId);
      let streams = this.providerStreams.get(ws);
      if (!streams) this.providerStreams.set(ws, (streams = new Map()));
      streams.set(String(reqId), { rawId: reqId, tag, payload, headers, instanceId });
    }
    // The stream's first chunk is the VM's current state, which can be a sign-in that finished long
    // ago (even one signed out since): only a `succeeded` that follows another phase is a new sign-in
    let sawUnfinished = false;
    const onValues =
      tag === "provider.auth.subscribe"
        ? (values: unknown[]) => {
            for (const value of values) {
              if (!succeededSignIn(value)) sawUnfinished = true;
              else if (sawUnfinished) this.noteSignIns(lostSandboxId, [value]);
            }
          }
        : undefined;
    bridge.forwardToClient(
      ws,
      reqId,
      tag,
      payload,
      headers,
      undefined,
      () => {
        if (!this.clients.has(ws)) return;
        // A stopping bridge still reports open while it fails its calls, so skip it by id
        const open = (id: string) => id !== lostSandboxId && this.bridges.get(id)?.isOpen() === true;
        const route = instanceId
          ? this.providerSetupRouter.route(
              ws.data.clientId,
              instanceId,
              tag,
              this.liveSandboxIds().filter(open),
              (id) => this.vmRunLoad(id, instanceId),
              true,
            )
          : null;
        const nextId =
          route?.kind === "vm"
            ? route.sandboxId
            : Array.from(this.bridges.values()).find((b) => b.sandbox.phase === "running" && open(b.sandbox.sandboxId))
                ?.sandbox.sandboxId;
        const next = nextId ? this.bridges.get(nextId) : undefined;
        if (next) {
          this.forwardProviderStream(next, ws, reqId, tag, payload, headers);
        } else {
          this.serveProviderStreamLocally(ws, reqId, tag, payload);
        }
      },
      onValues,
    );
  }

  /**
   * Moves the client's setup streams for an instance to the VM its setup command just went to, so
   * the panel follows the flow it started there.
   */
  private rehomeProviderStreams(ws: ServerWebSocket<HubWsData>, instanceId: string, bridge: HubVmBridge): void {
    const streams = this.providerStreams.get(ws);
    if (!streams) return;
    for (const [key, s] of streams) {
      const ref = ws.data.upstreamRequests.get(key);
      if (!ref) {
        streams.delete(key); // ended, interrupted, or served locally
        continue;
      }
      if (s.instanceId !== instanceId || ref.sandboxId === bridge.sandbox.sandboxId) continue;
      ws.data.upstreamRequests.delete(key);
      this.bridges.get(ref.sandboxId)?.sendInterrupt(ref.upReqId);
      this.forwardProviderStream(bridge, ws, s.rawId, s.tag, s.payload, s.headers);
    }
  }

  /** Running VMs that are not being destroyed, oldest first. */
  private liveSandboxIds(): string[] {
    return this.state
      .listHubSandboxes()
      .filter((s) => s.phase === "running" && !this.destroyingSandboxes.has(s.sandboxId))
      .map((s) => s.sandboxId);
  }

  private isLiveSandbox(sandboxId: string): boolean {
    return this.state.getHubSandbox(sandboxId)?.phase === "running" && !this.destroyingSandboxes.has(sandboxId);
  }

  /** Whether chats on this VM are running a turn: on this provider instance, or on any. */
  private vmRunLoad(sandboxId: string, instanceId: string): VmRunLoad {
    const load: VmRunLoad = { onInstance: false, any: false };
    for (const [threadId, row] of this.threadShells) {
      if (this.threadToSandbox.get(threadId) !== sandboxId) continue;
      const t = threadRunLoad(row, instanceId);
      load.onInstance ||= t.onInstance;
      load.any ||= t.any;
    }
    return load;
  }

  /**
   * Provider setup for one instance: the client's VM for that instance, never a VM where a chat
   * runs a turn on it (T3 restarts the provider on sign-in, which interrupts that turn). See
   * `ProviderSetupRouter`. Returns false when no VM runs, for the no-VM answers.
   */
  private async routeProviderSetup(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    tag: string,
    payload: unknown,
    headers: unknown,
  ): Promise<boolean> {
    const instanceId = providerInstanceIdOf(payload);
    if (!instanceId) return false;
    const isStream = PROVIDER_SETUP_STREAMS.has(tag);
    // Decided synchronously: frames are handled concurrently, and `subscribe` + `start` must agree
    const route = this.providerSetupRouter.route(
      ws.data.clientId,
      instanceId,
      tag,
      this.liveSandboxIds(),
      (id) => this.vmRunLoad(id, instanceId),
      isStream,
    );
    if (route.kind === "none") return false;
    const operation = tag.replace(/^provider\./, "");
    if (route.kind === "busy") {
      console.log(`[hub] ${tag} for ${instanceId} refused: every running VM has a chat running a turn on it`);
      sendRpcExitFail(ws, reqId, { _tag: "ProviderSetupError", instanceId, operation, detail: providerSetupBusyDetail(tag) });
      return true;
    }
    const sb = this.state.getHubSandbox(route.sandboxId);
    let bridge: HubVmBridge | null = null;
    try {
      if (sb) bridge = await this.ensureBridgeOpen(sb);
    } catch {
      bridge = null;
    }
    if (!bridge) {
      if (isStream) {
        this.serveProviderStreamLocally(ws, reqId, tag, payload);
      } else {
        sendRpcExitFail(ws, reqId, {
          _tag: "ProviderSetupError",
          instanceId,
          operation,
          detail: "The Boat VM for provider setup did not answer. Try again.",
        });
      }
      return true;
    }
    if (isStream) {
      this.forwardProviderStream(bridge, ws, reqId, tag, payload, headers);
      return true;
    }
    this.rehomeProviderStreams(ws, instanceId, bridge);
    const signOut = this.signOutHook(tag, payload);
    const sandboxId = bridge.sandbox.sandboxId;
    bridge.forwardToClient(ws, reqId, tag, payload, headers, (exit) => {
      signOut?.(exit);
      if (exit._tag === "Success") this.noteSignIns(sandboxId, [exit.value]);
    });
    return true;
  }

  /**
   * A `ProviderAuthState` reporting a finished sign-in on a VM: capture that VM's credentials now,
   * even if it was already signed in, so new VMs get the new copy. Once per flow.
   */
  private noteSignIns(sandboxId: string, values: unknown[]): void {
    for (const value of values) {
      const signIn = succeededSignIn(value);
      if (!signIn || !this.lifecycle.providerSessions.isEnabled(signIn.instanceId)) continue;
      if (signIn.flowId !== null) {
        const key = `${sandboxId}\0${signIn.instanceId}\0${signIn.flowId}`;
        if (this.capturedSignIns.has(key)) continue;
        this.capturedSignIns.add(key);
      }
      console.log(`[sessions] ${signIn.instanceId} sign-in succeeded on ${sandboxId}; capturing its session`);
      this.lifecycle.providerSessions.captureAfterSignIn(sandboxId, signIn.instanceId);
    }
  }

  /**
   * Forwards an environment stream the Hub keeps open (automations, previews...). When its VM goes
   * away (sleep, destroy) the stream moves to another open VM, or waits quietly for the next one,
   * instead of failing with "The environment request failed."
   */
  private forwardKeepOpenStream(
    bridge: HubVmBridge,
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    tag: string,
    payload: unknown,
    headers: unknown,
  ): void {
    const lostSandboxId = bridge.sandbox.sandboxId;
    bridge.forwardToClient(ws, reqId, tag, payload, headers, undefined, () => {
      if (!this.clients.has(ws) || !ws.data.localStreams.has(String(reqId))) return;
      const next = Array.from(this.bridges.values()).find(
        (b) => b.sandbox.sandboxId !== lostSandboxId && b.sandbox.phase === "running" && b.isOpen(),
      );
      if (next) this.forwardKeepOpenStream(next, ws, reqId, tag, payload, headers);
    });
  }

  /** Gives streams that were waiting for a VM to one whose bridge just opened. */
  private adoptKeepOpenStreams(sandboxId: string): void {
    const bridge = this.bridges.get(sandboxId);
    if (!bridge?.isOpen()) return;
    for (const client of this.clients) {
      for (const [key, sub] of client.data.localStreams) {
        if (!KEEP_OPEN_SUBSCRIPTIONS.has(sub.tag) || client.data.upstreamRequests.has(key)) continue;
        if (sub.tag === "subscribeDiscoveredLocalServers" && this.portGateway) continue;
        this.forwardKeepOpenStream(bridge, client, sub.rawId, sub.tag, sub.payload ?? {}, []);
      }
    }
  }

  /** Hands provider setup streams the Hub answered locally to a VM whose bridge just opened. */
  private adoptLocalProviderStreams(sandboxId: string): void {
    const bridge = this.bridges.get(sandboxId);
    if (!bridge?.isOpen()) return;
    for (const client of this.clients) {
      for (const [key, sub] of client.data.localStreams) {
        if (!PROVIDER_SETUP_STREAMS.has(sub.tag)) continue;
        client.data.localStreams.delete(key);
        this.forwardProviderStream(bridge, client, sub.rawId, sub.tag, sub.payload, []);
      }
    }
  }

  private signOutHook(tag: string, payload: unknown): PendingUpstreamCall["onExit"] {
    if (!PROVIDER_LOGOUT_METHODS.has(tag)) return undefined;
    const instanceId = (payload as { instanceId?: unknown } | null)?.instanceId;
    if (typeof instanceId !== "string") return undefined;
    const persisted = this.lifecycle.providerSessions.isEnabled(instanceId);
    return (exit) => {
      if (exit._tag !== "Success") return;
      // No other VM's earlier sign-in vouches for the instance anymore
      this.providerBook.forgetInstance(instanceId);
      if (persisted) this.lifecycle.providerSessions.forget(instanceId);
    };
  }

  createPairingLink(): { url: string; code: string; expiresAt: string } {
    if (!this.config.hub) throw new Error("Hub is not configured in sentinel.yaml");
    const { code, expiresAt } = this.auth.newPairingCode();
    const url = `https://${this.config.hub.host}/pair#token=${encodeURIComponent(code)}`;
    return { url, code, expiresAt };
  }

  /** Mint a long-lived machine Bearer token for headless MCP clients (e.g. Zumith). Stored hashed only. */
  mintClientToken(label = "machine"): { clientId: string; token: string; label: string; pairedAt: string } {
    if (!this.config.hub) throw new Error("Hub is not configured in sentinel.yaml");
    const token = randomToken(32);
    const clientId = randomUUID();
    const pairedAt = new Date().toISOString();
    const cleanLabel = label.trim() || "machine";
    this.state.updateHub((h) => {
      h.clients.push({
        id: clientId,
        tokenHash: hashToken(token),
        label: cleanLabel,
        pairedAt,
        lastSyncedSandboxId: null,
      });
    });
    console.log(`[hub] minted machine Bearer token for "${cleanLabel}" (clientId=${clientId})`);
    return { clientId, token, label: cleanLabel, pairedAt };
  }

  getAuth(): SlotAuth {
    return this.auth;
  }

  private buildDescriptor(): Record<string, unknown> {
    const hub = this.state.ensureHub(this.config.hub?.label ?? "Boat", Object.keys(this.state.getAllProjects(this.config)));
    const base = this.state.getTemplates().descriptor ?? {
      environmentId: hub.environmentId,
      label: hub.label,
      platform: { os: "linux", arch: "x64" },
      serverVersion: this.config.t3.version === "latest" ? "0.0.0" : this.config.t3.version,
      orchestrationProtocolVersion: 2,
      capabilities: {
        repositoryIdentity: true,
        connectionProbe: true,
        attachmentUploads: true,
        projectCloneTracking: true,
      },
    };
    const caps: Record<string, unknown> = {
      ...((base.capabilities as Record<string, unknown> | undefined) ?? {}),
      projectCloneTracking: true,
      mcpModeLimitHeader: true,
      linkFence: true,
      peerLinkPairingCodes: true,
    };
    delete caps.accessTokenRenewal;
    // Strip capabilities harvested from VM templates that the Hub HTTP layer does not serve directly
    delete caps.linkThreadStream;
    delete caps.linkClientPairing;
    delete caps.linkPairingForLink;
    delete caps.mcpHostedApproval;
    delete caps.mcpApprovalCodes;
    if (this.config.hub?.preview?.mode === "desktop-proxy") delete caps.serverBrowser;
    return {
      ...base,
      environmentId: hub.environmentId,
      label: hub.label,
      capabilities: caps,
    };
  }

  /** `subscribeAuthAccess` snapshot: paired clients (including peer links) and active pairing codes. */
  private buildAuthAccessSnapshot(currentClientId: string): Record<string, unknown> {
    const hub = this.state.getHub();
    const connectedIds = new Set(Array.from(this.clients, (c) => c.data.clientId));
    const session = this.buildAuthSession();
    const legacySet = new Set<string>(DEFAULT_T3_SCOPES);
    const filterLegacy = (perms: readonly string[]): string[] => perms.filter((s) => legacySet.has(s));
    const pairingLinks = this.auth.listPairingLinks().map((entry) => {
      const perms = entry.scopes ?? [...DEFAULT_T3_PERMISSIONS];
      return {
        id: entry.id,
        scopes: filterLegacy(perms),
        permissions: perms,
        subject: entry.purpose === "peer-link" ? "peer-link" : "pairing",
        ...(entry.label ? { label: entry.label } : {}),
        createdAt: entry.createdAt,
        expiresAt: entry.expiresAt,
      };
    });
    return {
      version: 1,
      revision: Math.max(this.authAccessRevision, (hub?.clients.length ?? 0) + pairingLinks.length),
      type: "snapshot",
      payload: {
        pairingLinks,
        clientSessions: (hub?.clients ?? []).map((c) => {
          const perms = c.access ? mcpClientScopes(c.access) : (session.permissions as string[]);
          const scopes = c.access ? filterLegacy(perms) : (session.scopes as string[]);
          return {
            sessionId: c.id,
            subject: c.label,
            scopes,
            permissions: perms,
            method: "bearer-access-token",
            client: { label: c.label, deviceType: c.peerLink ? "bot" : "unknown" },
            issuedAt: c.pairedAt,
            expiresAt: c.expiresAt ?? session.expiresAt,
            lastConnectedAt: null,
            connected: connectedIds.has(c.id),
            current: c.id === currentClientId,
          };
        }),
      },
    };
  }

  private broadcastAuthAccessSnapshot(): void {
    this.authAccessRevision += 1;
    for (const client of this.clients) {
      for (const [, sub] of client.data.localStreams) {
        if (sub.tag === "subscribeAuthAccess") {
          sendRpcFrame(client, {
            _tag: "Chunk",
            requestId: sub.rawId,
            values: [this.buildAuthAccessSnapshot(client.data.clientId)],
          });
        }
      }
    }
  }

  private buildAuthSession(): Record<string, unknown> {
    const expiresAt = new Date(Date.now() + CLIENT_TOKEN_TTL_SECS * 1000).toISOString();
    const base = this.state.getTemplates().authSession ?? {
      authenticated: true,
      auth: {
        policy: "remote-reachable",
        bootstrapMethods: ["one-time-token"],
        sessionMethods: ["bearer-access-token"],
        sessionCookieName: "t3_session",
      },
      scopes: [...DEFAULT_T3_SCOPES],
      permissions: [...DEFAULT_T3_PERMISSIONS],
      sessionMethod: "bearer-access-token",
    };
    const authDesc =
      base.auth && typeof base.auth === "object"
        ? { ...(base.auth as Record<string, unknown>), sessionMethods: ["bearer-access-token"] }
        : {
            policy: "remote-reachable",
            bootstrapMethods: ["one-time-token"],
            sessionMethods: ["bearer-access-token"],
            sessionCookieName: "t3_session",
          };
    return {
      ...base,
      authenticated: true,
      auth: authDesc,
      scopes: Array.isArray(base.scopes) && base.scopes.length > 0 ? base.scopes : [...DEFAULT_T3_SCOPES],
      permissions:
        Array.isArray(base.permissions) && base.permissions.length > 0
          ? base.permissions
          : [...DEFAULT_T3_PERMISSIONS],
      sessionMethod: "bearer-access-token",
      expiresAt,
    };
  }

  private buildHubServerConfig(): Record<string, unknown> {
    const hub = this.state.ensureHub(this.config.hub?.label ?? "Boat", Object.keys(this.state.getAllProjects(this.config)));
    const desc = this.buildDescriptor();
    const cached = hub.serverConfig;
    if (cached && typeof cached === "object") {
      const cachedAuth =
        cached.auth && typeof cached.auth === "object"
          ? {
              ...(cached.auth as Record<string, unknown>),
              policy: "remote-reachable",
              sessionMethods: ["bearer-access-token"],
            }
          : {
              policy: "remote-reachable",
              bootstrapMethods: ["one-time-token"],
              sessionMethods: ["bearer-access-token"],
              sessionCookieName: "t3_session",
            };
      return {
        ...cached,
        ...(this.config.t3.updateProviderClis !== false ? { providers: maskSelfUpdatingAdvisories(cached.providers) } : {}),
        environment: desc,
        auth: cachedAuth,
      };
    }
    // Fallback before first VM/bake harvests the real ServerConfig
    return {
      environment: desc,
      auth: {
        policy: "remote-reachable",
        bootstrapMethods: ["one-time-token"],
        sessionMethods: ["bearer-access-token"],
        sessionCookieName: "t3_session",
      },
      cwd: "/home/user/workspace",
      keybindingsConfigPath: "/home/user/.t3/userdata/keybindings.json",
      keybindings: [],
      issues: [],
      // Placeholders until a VM reports the real list. Every model needs `capabilities`
      // (nullable but required): the client silently drops a provider whose model lacks it.
      providers: [
        fallbackProvider("claudeAgent", [
          { slug: "claude-opus-5-5", name: "Opus 5.5" },
          { slug: "claude-sonnet-5-5", name: "Sonnet 5.5" },
        ]),
        ...(this.config.llmProxy?.codex ? [fallbackProvider("codex", [{ slug: "gpt-5.5", name: "GPT-5.5" }])] : []),
      ],
      availableEditors: [],
      // Required by the client's ServerConfig; the Hub exports no telemetry
      observability: {
        logsDirectoryPath: "/home/user/.t3/userdata/logs",
        localTracingEnabled: false,
        otlpTracesEnabled: false,
        otlpMetricsEnabled: false,
        otlpLogsEnabled: false,
      },
      // Every ServerSettings key has a decoding default; a VM's real settings replace these
      settings: {},
    };
  }

  private buildProjectShell(key: string, proj: ProjectConfig): Record<string, unknown> {
    const hub = this.state.ensureHub(this.config.hub?.label ?? "Boat", Object.keys(this.state.getAllProjects(this.config)));
    const now = new Date().toISOString();
    const projectId = hub.projectIds[key] ?? randomUUID();
    if (!hub.projectIds[key]) {
      this.state.updateHub((h) => {
        h.projectIds[key] = projectId;
      });
    }
    // The app offers "Run on Boat" for a local project whose repository identity matches; a VM's
    // captured identity wins, else it is derived from the project's repo like a T3 server does
    const derivedIdentity = proj.repo ? repositoryIdentityFor(proj.repo, proj.workdir) : null;
    const cached = hub.projectTemplates[key]?.shell;
    if (cached && typeof cached === "object") {
      const captured = (cached as { repositoryIdentity?: unknown }).repositoryIdentity;
      return {
        ...cached,
        id: projectId,
        title: key,
        workspaceRoot: proj.workdir,
        ...(!captured && derivedIdentity ? { repositoryIdentity: derivedIdentity } : {}),
      };
    }
    return {
      id: projectId,
      title: key,
      workspaceRoot: proj.workdir,
      ...(derivedIdentity ? { repositoryIdentity: derivedIdentity } : {}),
      defaultModelSelection: null,
      scripts: [],
      createdAt: now,
      updatedAt: now,
      deletedAt: null,
    };
  }

  private buildHubProjects(): Record<string, unknown>[] {
    const allProjects = this.state.getAllProjects(this.config);
    const out: Record<string, unknown>[] = [];
    for (const [key, proj] of Object.entries(allProjects)) {
      if (proj.registerProject === false) continue;
      out.push(this.buildProjectShell(key, proj));
    }
    return out;
  }

  /** Push a newly registered project live into all connected T3 Desktop & Mobile clients. */
  notifyProjectAdded(projectKey: string): void {
    const proj = this.state.getAllProjects(this.config)[projectKey];
    if (!proj || proj.registerProject === false) return;
    const shell = this.buildProjectShell(projectKey, proj);
    this.broadcastShellItem({
      kind: "project.updated",
      sequence: this.state.nextHubSequence(),
      project: shell,
    });
  }

  /** Notify all connected T3 Desktop & Mobile clients that a dynamic project was removed. */
  notifyProjectRemoved(projectId: string): void {
    this.broadcastShellItem({
      kind: "project.removed",
      sequence: this.state.nextHubSequence(),
      projectId,
    });
  }

  private buildMergedShellSnapshot(): Record<string, unknown> {
    const hub = this.state.ensureHub(this.config.hub?.label ?? "Boat", Object.keys(this.state.getAllProjects(this.config)));
    return {
      schemaVersion: 2,
      snapshotSequence: hub.sequence,
      projects: this.buildHubProjects(),
      threads: Array.from(this.threadShells, ([threadId, row]) => this.servedShellRow(threadId, row)),
      archivedThreads: [],
    };
  }

  async handleHttp(req: Request, server: Bun.Server<HubSocketData>): Promise<Response | undefined> {
    if (req.method === "OPTIONS") {
      return withCors(new Response(null, { status: 204 }));
    }

    const url = new URL(req.url);
    const path = url.pathname;
    if (req.method === "GET" && path === "/robots.txt") {
      return applySecurityHeaders(new Response(ROBOTS_TXT, { headers: { "content-type": "text/plain; charset=utf-8" } }));
    }
    if (req.method === "GET" && path === "/health") {
      const activeSandboxes = this.state.listHubSandboxes().filter((s) => s.phase !== "destroying").length;
      return withCors(
        Response.json({
          ok: true,
          provider: this.boat.name,
          activeSandboxes,
          maxSandboxes: this.config.hub?.maxSandboxes ?? 10,
        }),
      );
    }
    if (path === "/mcp" || path === "/mcp/") {
      return this.mcp.handleHttp(req);
    }
    const mcpOAuthResponse = await this.mcpOAuth.handleHttp(req, url);
    if (mcpOAuthResponse) {
      return withCors(mcpOAuthResponse);
    }
    const ip = clientIpFromRequest(req);
    const hub = this.state.ensureHub(this.config.hub?.label ?? "Boat", Object.keys(this.state.getAllProjects(this.config)));

    // 1. Discovery descriptor
    if (req.method === "GET" && path === "/.well-known/t3/environment") {
      return withCors(Response.json(this.buildDescriptor()));
    }

    // 2. Pairing token exchange (rate-limited against brute-force guessing)
    if (req.method === "POST" && path === "/oauth/token") {
      if (this.rateLimiter) {
        const limit = this.rateLimiter.check("hub-pair", ip, 5, 15 * 60_000);
        if (!limit.allowed) return withCors(rateLimitedResponse(limit.retryAfterSecs));
      }
      const form = new URLSearchParams(await req.text());
      const code = form.get("subject_token") ?? "";
      if (!this.auth.redeemPairingCode(code)) {
        this.rateLimiter?.recordFailure("hub-pair", ip, 15 * 60_000);
        return withCors(Response.json({ error: "invalid_grant" }, { status: 400 }));
      }
      this.rateLimiter?.recordSuccess("hub-pair", ip);
      const token = randomToken(32);
      const label = form.get("client_label")?.trim() || form.get("client_device_type")?.trim() || "T3 client";
      this.state.updateHub((h) => {
        h.clients.push({
          id: randomUUID(),
          tokenHash: hashToken(token),
          label,
          pairedAt: new Date().toISOString(),
          lastSyncedSandboxId: null,
        });
      });
      this.broadcastAuthAccessSnapshot();
      const session = this.buildAuthSession();
      const scopes = (session.scopes as string[]).join(" ");
      console.log(`[hub] paired new T3 client (${label})`);
      return withCors(
        Response.json({
          access_token: token,
          issued_token_type: "urn:ietf:params:oauth:token-type:access_token",
          token_type: "Bearer",
          expires_in: CLIENT_TOKEN_TTL_SECS,
          scope: scopes,
        }),
      );
    }

    // 3. Session probe
    if (req.method === "GET" && path === "/api/auth/session") {
      const client = authenticateClient(hub.clients, req.headers);
      if (!client) {
        return withCors(Response.json({ error: "unauthorized" }, { status: 401 }));
      }
      return withCors(Response.json({ ...this.buildAuthSession(), sessionId: client.id }));
    }

    // 3b. Mint a pairing code (interactive or peer-link) for T3 Desktop Settings / LinkRequestCard
    if (req.method === "POST" && path === "/api/auth/pairing-token") {
      const client = authenticateClient(hub.clients, req.headers);
      if (!client) return withCors(Response.json({ error: "unauthorized" }, { status: 401 }));
      let body: Record<string, unknown> = {};
      try {
        const text = await req.text();
        if (text.trim()) {
          const parsed = JSON.parse(text);
          if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
            return withCors(Response.json({ error: "invalid_request", message: "Expected a JSON object" }, { status: 400 }));
          }
          body = parsed as Record<string, unknown>;
        }
      } catch {
        return withCors(Response.json({ error: "invalid_request", message: "Invalid JSON body" }, { status: 400 }));
      }
      const rawLabel = body.label;
      let label: string | undefined;
      if (rawLabel !== undefined) {
        if (typeof rawLabel !== "string" || !rawLabel.trim()) {
          return withCors(Response.json({ error: "invalid_request", message: "label must be a non-empty string" }, { status: 400 }));
        }
        label = rawLabel.trim();
      }
      const rawPurpose = body.purpose;
      if (rawPurpose !== undefined && rawPurpose !== "peer-link") {
        return withCors(Response.json({ error: "invalid_request", message: "Unsupported pairing purpose" }, { status: 400 }));
      }
      const rawAccess = body.access;
      if (rawAccess !== undefined && !isAuthMcpClientAccess(rawAccess)) {
        return withCors(Response.json({ error: "invalid_request", message: "Invalid access level" }, { status: 400 }));
      }
      if (rawPurpose === "peer-link" && !rawAccess) {
        return withCors(Response.json({ error: "invalid_request", message: "peer-link pairing codes require an access level" }, { status: 400 }));
      }
      const rawScopes = body.scopes;
      let scopes: string[] | undefined;
      if (rawScopes !== undefined) {
        if (!Array.isArray(rawScopes) || !rawScopes.every((s) => typeof s === "string")) {
          return withCors(Response.json({ error: "invalid_request", message: "scopes must be an array of strings" }, { status: 400 }));
        }
        scopes = rawScopes as string[];
      }
      const issued = this.auth.newPairingCode({
        label,
        access: rawAccess as AuthMcpClientAccess | undefined,
        purpose: rawPurpose === "peer-link" ? "peer-link" : undefined,
        scopes,
      });
      this.broadcastAuthAccessSnapshot();
      const result: Record<string, unknown> = {
        id: issued.id,
        credential: issued.code,
        ...(issued.label ? { label: issued.label } : {}),
        expiresAt: issued.expiresAt,
        ...(issued.purpose ? { purpose: issued.purpose } : {}),
        ...(issued.access ? { access: issued.access } : {}),
      };
      return withCors(
        Response.json(result, {
          headers: { "cache-control": "no-store", pragma: "no-cache" },
        }),
      );
    }

    // 3c. Revoke an active pairing link
    if (req.method === "POST" && path === "/api/auth/pairing-links/revoke") {
      const client = authenticateClient(hub.clients, req.headers);
      if (!client) return withCors(Response.json({ error: "unauthorized" }, { status: 401 }));
      let body: { id?: unknown };
      try {
        body = (await req.json()) as { id?: unknown };
      } catch {
        return withCors(Response.json({ error: "invalid_request" }, { status: 400 }));
      }
      if (typeof body?.id !== "string" || !body.id.trim()) {
        return withCors(Response.json({ error: "invalid_request", message: "id is required" }, { status: 400 }));
      }
      const revoked = this.auth.revokePairingLink(body.id.trim());
      if (revoked) this.broadcastAuthAccessSnapshot();
      return withCors(Response.json({ revoked }));
    }

    // 3d. Revoke a paired client or peer-link session
    if (req.method === "POST" && path === "/api/auth/clients/revoke") {
      const client = authenticateClient(hub.clients, req.headers);
      if (!client) return withCors(Response.json({ error: "unauthorized" }, { status: 401 }));
      let body: { sessionId?: unknown };
      try {
        body = (await req.json()) as { sessionId?: unknown };
      } catch {
        return withCors(Response.json({ error: "invalid_request" }, { status: 400 }));
      }
      if (typeof body?.sessionId !== "string" || !body.sessionId.trim()) {
        return withCors(Response.json({ error: "invalid_request", message: "sessionId is required" }, { status: 400 }));
      }
      const targetId = body.sessionId.trim();
      if (targetId === client.id) {
        return withCors(
          Response.json(
            {
              _tag: "EnvironmentOperationForbiddenError",
              reason: "current_session_revoke_not_allowed",
              message: "Cannot revoke the current session.",
            },
            { status: 403 },
          ),
        );
      }
      let revoked = false;
      this.state.updateHub((h) => {
        const before = h.clients.length;
        h.clients = h.clients.filter((c) => c.id !== targetId);
        revoked = h.clients.length < before;
      });
      if (revoked) {
        for (const ws of this.clients) {
          if (ws.data.clientId === targetId) ws.close(4001, "Session revoked");
        }
        this.broadcastAuthAccessSnapshot();
      }
      return withCors(Response.json({ revoked }));
    }

    // 3e. Revoke all other client sessions
    if (req.method === "POST" && path === "/api/auth/clients/revoke-others") {
      const client = authenticateClient(hub.clients, req.headers);
      if (!client) return withCors(Response.json({ error: "unauthorized" }, { status: 401 }));
      let revokedCount = 0;
      this.state.updateHub((h) => {
        const before = h.clients.length;
        h.clients = h.clients.filter((c) => c.id === client.id);
        revokedCount = before - h.clients.length;
      });
      if (revokedCount > 0) {
        for (const ws of this.clients) {
          if (ws.data.clientId !== client.id) ws.close(4001, "Session revoked");
        }
        this.broadcastAuthAccessSnapshot();
      }
      return withCors(Response.json({ revokedCount }));
    }

    // 4. WebSocket tickets
    const ticketMatch = /^\/api\/auth\/websocket-ticket(?:\/(rpc|media))?$/.exec(path);
    if (req.method === "POST" && ticketMatch) {
      const client = authenticateClient(hub.clients, req.headers);
      if (!client) return withCors(Response.json({ error: "unauthorized" }, { status: 401 }));
      const use = (ticketMatch[1] ?? "rpc") as TicketUse;
      return withCors(Response.json(this.auth.issueTicket(use, client.id)));
    }

    // 5. Traces no-op
    if (req.method === "POST" && path === "/api/observability/v1/traces") {
      return withCors(new Response(null, { status: 200 }));
    }

    // 6. Merged HTTP shell snapshot
    if (req.method === "GET" && path === "/api/orchestration/shell") {
      if (!authenticateClient(hub.clients, req.headers)) {
        return withCors(Response.json({ error: "unauthorized" }, { status: 401 }));
      }
      return withCors(Response.json(this.buildMergedShellSnapshot()));
    }

    // 7. Attachment upload route (staged locally if pre-spawn, else proxied to owning VM)
    if (req.method === "POST" && path.startsWith(ATTACHMENT_UPLOAD_ROUTE_PREFIX)) {
      const uploadToken = path.slice(ATTACHMENT_UPLOAD_ROUTE_PREFIX.length);
      const stagedId = this.stagedUploadTokens.get(uploadToken);
      if (stagedId) return withCors(await this.receiveStagedUpload(req, uploadToken, stagedId));
      const sandboxId = this.urlTokenToSandbox.get(uploadToken);
      const sb = sandboxId ? this.state.getHubSandbox(sandboxId) : undefined;
      if (sb && sb.phase === "running") {
        return this.proxyHttpToSandbox(sb, req, url, true);
      }
      return withCors(new Response("Not Found", { status: 404 }));
    }

    // 8. Asset GET route (proxied to owning VM)
    if ((req.method === "GET" || req.method === "HEAD") && path.startsWith("/api/assets/")) {
      const suffix = path.slice("/api/assets/".length);
      const token = suffix.split("/")[0] ?? "";
      const stagedAssetId = this.stagedAssetTokens.get(token);
      if (stagedAssetId) {
        const staged = this.stagedAttachments.get(stagedAssetId);
        if (!staged?.bytes) return withCors(new Response("Not Found", { status: 404 }));
        return withCors(new Response(req.method === "HEAD" ? null : Buffer.from(staged.bytes), { headers: stagedAssetHeaders(staged) }));
      }
      const cached = this.cachedAssetForToken(token);
      if (cached) {
        return withCors(new Response(req.method === "HEAD" ? null : Bun.file(cached.path), { headers: stagedAssetHeaders(cached.asset) }));
      }
      const sandboxId = this.urlTokenToSandbox.get(token);
      const sb = sandboxId ? this.state.getHubSandbox(sandboxId) : this.anyRunningSandbox();
      if (sb && sb.phase === "running") {
        return this.proxyHttpToSandbox(sb, req, url, true);
      }
      return withCors(new Response("Not Found", { status: 404 }));
    }

    // 8b. Single-domain Edge Worker preview bootstrap (verifies __t3p on hub.host, lazily exposes port, redirects to Worker with __t3e)
    if ((req.method === "GET" || req.method === "HEAD") && path === PREVIEW_BOOTSTRAP_PATH && this.portGateway) {
      return this.portGateway.handleHubBootstrap(req);
    }

    // 9. Media routes (preview stream, device hub): piped to the chat's VM, sockets and HTTP alike
    const isUpgrade = req.headers.get("upgrade")?.toLowerCase() === "websocket";
    if (isMediaPath(path)) {
      // `<img>`, downloads and WebSockets can't set headers: the app sends a `media` wsTicket instead
      const wsTicket = url.searchParams.get("wsTicket");
      const clientId =
        (wsTicket ? this.auth.checkTicket(wsTicket, "media") : null) ?? authenticateClient(hub.clients, req.headers)?.id ?? null;
      if (!clientId) {
        return withCors(Response.json({ error: "unauthorized" }, { status: 401 }));
      }
      if (path.startsWith(PREVIEW_STREAM_PREFIX) && !mediaThreadId(url)) {
        return withCors(new Response("Not Found", { status: 404 }));
      }
      if (!isUpgrade) return this.proxyMediaHttp(req, url);
      // Upgrade first: past auth, every failure is a close code the preview client knows how to read
      const upgraded = server.upgrade(req, { data: newMediaWsData(clientId, url, this.previewStreamTuneOptions()) });
      if (!upgraded) return withCors(new Response("WebSocket upgrade failed", { status: 400 }));
      return undefined;
    }

    // 9b. Native T3 Desktop loopback preview tunnel (`/api/preview/tunnel?port=<port>`)
    if (path === PREVIEW_TUNNEL_PATH) {
      const wsTicket = url.searchParams.get("wsTicket");
      const clientId =
        (wsTicket ? (this.auth.checkTicket(wsTicket, "media") ?? this.auth.checkTicket(wsTicket, "rpc")) : null) ??
        authenticateClient(hub.clients, req.headers)?.id ??
        null;
      if (!clientId) {
        return withCors(Response.json({ error: "unauthorized" }, { status: 401 }));
      }
      const res = await this.tunnel.handleUpgrade(req, url, server, clientId);
      return res ? withCors(res) : undefined;
    }

    // 10. WebSocket upgrade
    if (isUpgrade) {
      const wsTicket = url.searchParams.get("wsTicket");
      const ticketClientId = wsTicket ? this.auth.checkTicket(wsTicket, "rpc") : null;
      const bearerClient = ticketClientId ? null : authenticateClient(hub.clients, req.headers);
      const clientId = ticketClientId ?? bearerClient?.id ?? null;
      if (!clientId) {
        return withCors(Response.json({ error: "unauthorized" }, { status: 401 }));
      }
      const upgraded = server.upgrade(req, {
        data: {
          kind: "hub",
          clientId,
          frameParts: url.searchParams.get("frameParts") === "1",
          localStreams: new Map(),
          upstreamRequests: new Map(),
        },
      });
      if (!upgraded) return withCors(new Response("WebSocket upgrade failed", { status: 400 }));
      return undefined;
    }

    // 11. Other authenticated HTTP requests -> forward to any running sandbox if available
    if (!authenticateClient(hub.clients, req.headers)) {
      return withCors(Response.json({ error: "unauthorized" }, { status: 401 }));
    }
    // Thread snapshots go to the thread's own VM. Another VM answers 404, and the client then treats
    // the thread as deleted; a 503 makes it fall back to the socket, which the Hub serves while booting.
    const threadRoute = /^\/api\/orchestration\/threads\/([^/]+)/.exec(path);
    if (threadRoute) {
      const tid = decodeURIComponent(threadRoute[1]);
      const ownerId = this.pendingThreads.has(tid) ? undefined : this.threadToSandbox.get(tid);
      const owner = ownerId ? this.state.getHubSandbox(ownerId) : undefined;
      if (owner?.phase === "running") return this.proxyHttpToSandbox(owner, req, url, false);
      if (this.pendingThreads.has(tid) || owner) {
        return withCors(Response.json({ error: "thread_starting" }, { status: 503 }));
      }
    }
    const fallback = this.anyRunningSandbox();
    if (fallback) {
      return this.proxyHttpToSandbox(fallback, req, url, false);
    }
    return withCors(Response.json({ error: "not_found" }, { status: 404 }));
  }

  onWsOpen(ws: ServerWebSocket<HubWsData>): void {
    this.clients.add(ws);
    console.log(`[hub-ws] client connected (clientId=${ws.data.clientId}, total=${this.clients.size})`);
  }

  onWsClose(ws: ServerWebSocket<HubWsData>, code?: number, reason?: string): void {
    this.clients.delete(ws);
    console.log(`[hub-ws] client disconnected (clientId=${ws.data.clientId}, code=${code ?? 0}, reason=${reason ?? ""})`);
    for (const [, ref] of ws.data.upstreamRequests) {
      this.bridges.get(ref.sandboxId)?.sendInterrupt(ref.upReqId);
    }
    this.removeWorktreeSetupSubsForWs(ws);
    for (const key of Array.from(this.fanoutStreams.get(ws)?.keys() ?? [])) this.closeFanoutStream(ws, key);
    this.fanoutStreams.delete(ws);
    for (const key of Array.from(this.discoveredServersSubs.get(ws)?.keys() ?? [])) this.closeDiscoveredServersStream(ws, key);
    this.discoveredServersSubs.delete(ws);
    ws.data.upstreamRequests.clear();
    ws.data.localStreams.clear();
  }

  onMediaOpen(ws: ServerWebSocket<HubMediaWsData>): void {
    this.media.open(ws);
  }

  onMediaMessage(ws: ServerWebSocket<HubMediaWsData>, msg: string | Buffer): void {
    this.media.message(ws, msg);
  }

  onMediaClose(ws: ServerWebSocket<HubMediaWsData>, code?: number, reason?: string): void {
    this.media.close(ws, code, reason);
  }

  /** Open media sockets piped to a VM (every VM when omitted). */
  mediaSocketCount(sandboxId?: string): number {
    return this.media.count(sandboxId);
  }

  onTunnelOpen(ws: ServerWebSocket<HubTunnelWsData>): void {
    this.tunnel.open(ws);
  }

  onTunnelMessage(ws: ServerWebSocket<HubTunnelWsData>, msg: string | Buffer): void {
    this.tunnel.message(ws, msg);
  }

  onTunnelClose(ws: ServerWebSocket<HubTunnelWsData>, code?: number, reason?: string): void {
    this.tunnel.close(ws, code, reason);
  }

  /** Open native preview tunnel sockets piped to a VM (every VM when omitted). */
  tunnelSocketCount(sandboxId?: string): number {
    return this.tunnel.count(sandboxId);
  }

  private previewStreamTuneOptions(): PreviewStreamTuneOptions | undefined {
    const preview = this.config.hub?.preview;
    if (!preview) return undefined;
    const tune: PreviewStreamTuneOptions = {};
    if (preview.streamMaxWidth) tune.maxWidth = preview.streamMaxWidth;
    if (preview.streamMaxHeight) tune.maxHeight = preview.streamMaxHeight;
    if (preview.streamQuality) tune.quality = preview.streamQuality;
    if (preview.coalesceInput === true) tune.coalesceInput = true;
    return Object.keys(tune).length > 0 ? tune : undefined;
  }

  onWsMessage(ws: ServerWebSocket<HubWsData>, msg: string | Buffer): void {
    const raw = typeof msg === "string" ? msg : new TextDecoder().decode(msg);
    const frames = decodeRpcFrames<RpcClientFrame>(raw);
    if (frames.length === 0) {
      console.warn(`[hub-ws] unparsed frame (${raw.length}B): ${raw.slice(0, 120)}`);
      return;
    }
    for (const frame of frames) {
      if (frame._tag === "Request") {
        console.log(`[hub-ws] req id=${JSON.stringify(frame.id)} (${typeof frame.id}) tag=${frame.tag}`);
      }
      void this.handleClientFrame(ws, frame).catch((err) => {
        console.error("[hub] client frame error:", err);
      });
    }
  }

  private async handleClientFrame(ws: ServerWebSocket<HubWsData>, frame: RpcClientFrame): Promise<void> {
    if (frame._tag === "Ping") {
      sendRpcFrame(ws, { _tag: "Pong" });
      return;
    }
    if (frame._tag === "Pong") return;

    if (frame._tag === "Ack") {
      const reqKey = frame.requestId !== undefined ? String(frame.requestId) : "";
      const ref = ws.data.upstreamRequests.get(reqKey);
      if (ref) {
        this.bridges.get(ref.sandboxId)?.sendAck(ref.upReqId);
      }
      return;
    }

    if (frame._tag === "Interrupt") {
      const rawReqId = frame.requestId ?? "";
      const reqKey = String(rawReqId);
      ws.data.localStreams.delete(reqKey);
      this.removeWorktreeSetupSub(ws, reqKey);
      this.closeFanoutStream(ws, reqKey);
      this.closeDiscoveredServersStream(ws, reqKey);
      const ref = ws.data.upstreamRequests.get(reqKey);
      if (ref) {
        ws.data.upstreamRequests.delete(reqKey);
        this.bridges.get(ref.sandboxId)?.sendInterrupt(ref.upReqId);
      }
      // A real T3 server ends an interrupted request with an Interrupt cause
      sendRpcFrame(ws, {
        _tag: "Exit",
        requestId: rawReqId,
        exit: { _tag: "Failure", cause: [{ _tag: "Interrupt", fiberId: null }] },
      });
      return;
    }

    if (frame._tag !== "Request" || frame.id === undefined || !frame.tag) return;
    const reqId = frame.id;
    const reqKey = String(frame.id);
    const tag = frame.tag;
    const payload = frame.payload;
    const headers = frame.headers ?? [];

    // 1. Environment-level Hub RPCs
    if (tag === "server.getConfig") {
      sendRpcExitSuccess(ws, reqId, this.buildHubServerConfig());
      return;
    }
    if (tag === "subscribeServerConfig") {
      ws.data.localStreams.set(reqKey, { rawId: reqId, tag });
      sendRpcFrame(ws, {
        _tag: "Chunk",
        requestId: reqId,
        values: [{ version: 1, type: "snapshot", config: this.buildHubServerConfig() }],
      });
      return;
    }
    if (tag === "subscribeServerLifecycle") {
      ws.data.localStreams.set(reqKey, { rawId: reqId, tag });
      const hub = this.state.getHub();
      const desc = this.buildDescriptor();
      const events =
        hub?.lifecycleEvents && hub.lifecycleEvents.length > 0
          ? hub.lifecycleEvents.map((ev) => {
              if (ev && typeof ev === "object") {
                const obj = ev as Record<string, unknown>;
                const p = obj.payload && typeof obj.payload === "object" ? (obj.payload as Record<string, unknown>) : null;
                if (p && "environment" in p) {
                  return { ...obj, payload: { ...p, environment: desc } };
                }
              }
              return ev;
            })
          : [
              {
                version: 1,
                sequence: 1,
                type: "ready",
                payload: { at: new Date().toISOString(), environment: desc },
              },
            ];
      sendRpcFrame(ws, { _tag: "Chunk", requestId: reqId, values: events });
      return;
    }
    if (tag === "subscribeAuthAccess") {
      ws.data.localStreams.set(reqKey, { rawId: reqId, tag });
      sendRpcFrame(ws, { _tag: "Chunk", requestId: reqId, values: [this.buildAuthAccessSnapshot(ws.data.clientId)] });
      return;
    }
    if (tag === "orchestration.subscribeShell") {
      ws.data.localStreams.set(reqKey, { rawId: reqId, tag });
      const snapshot = this.buildMergedShellSnapshot();
      const items: unknown[] = [{ kind: "snapshot", snapshot }];
      if ((payload as Record<string, unknown> | undefined)?.requestCompletionMarker) {
        items.push({ kind: "synchronized" });
      }
      sendRpcFrame(ws, { _tag: "Chunk", requestId: reqId, values: items });
      return;
    }
    if (tag === "orchestration.getArchivedShellSnapshot") {
      const hub = this.state.ensureHub();
      sendRpcExitSuccess(ws, reqId, {
        schemaVersion: 2,
        snapshotSequence: hub.sequence,
        projects: this.buildHubProjects(),
        threads: [],
      });
      return;
    }
    if (tag === "orchestration.getOlderSettledThreads") {
      // The merged snapshot already lists every thread (VM shells are read without `omitOlderSettled`)
      sendRpcExitSuccess(ws, reqId, { snapshotSequence: this.state.ensureHub().sequence, threads: [], counts: [] });
      return;
    }
    if (tag === "subscribeTerminalMetadata") {
      ws.data.localStreams.set(reqKey, { rawId: reqId, tag });
      sendRpcFrame(ws, { _tag: "Chunk", requestId: reqId, values: [{ type: "snapshot", terminals: [] }] });
      return;
    }
    if (tag === "subscribeWorktreeSetup") {
      const tid = extractThreadId(payload);
      ws.data.localStreams.set(reqKey, { rawId: reqId, tag });
      if (tid) {
        let subs = this.worktreeSetupSubs.get(tid);
        if (!subs) {
          subs = new Set();
          this.worktreeSetupSubs.set(tid, subs);
        }
        subs.add({ ws, reqKey, reqId });
        sendRpcFrame(ws, {
          _tag: "Chunk",
          requestId: reqId,
          values: [this.worktreeSetupSnapshots.get(tid) ?? null],
        });
      }
      return;
    }
    if (tag === "worktreeSetup.cancel") {
      sendRpcExitSuccess(ws, reqId, { cancelled: false });
      return;
    }
    if (tag === "subscribeProjectClones") {
      ws.data.localStreams.set(reqKey, { rawId: reqId, tag });
      sendRpcFrame(ws, {
        _tag: "Chunk",
        requestId: reqId,
        values: [Array.from(this.activeProjectClones.values())],
      });
      return;
    }
    if (tag === "projectClone.start") {
      await this.handleProjectCloneStart(ws, reqId, (payload ?? {}) as Record<string, unknown>);
      return;
    }
    if (tag === "projectClone.cancel") {
      const pid = String((payload as Record<string, unknown> | undefined)?.projectId ?? "");
      sendRpcExitSuccess(ws, reqId, { applied: this.cancelProjectClone(pid) });
      return;
    }
    if (tag === "projectClone.retry") {
      const pid = String((payload as Record<string, unknown> | undefined)?.projectId ?? "");
      const projKey = this.projectKeyFromHubId(pid);
      const existing = this.activeProjectClones.get(pid);
      // Like T3's own tracker: only a failed or cancelled clone is retried, never one still baking
      if (projKey && existing && (existing.phase === "failed" || existing.phase === "cancelled")) {
        this.startBackgroundProjectBake(pid, projKey, existing.remoteUrl, existing.destinationPath);
        sendRpcExitSuccess(ws, reqId, { applied: true });
      } else {
        sendRpcExitSuccess(ws, reqId, { applied: false });
      }
      return;
    }
    if (tag === "subscribeVcsStatus" || tag === "subscribeVcsBranch") {
      await this.handleWorkspaceRpc(ws, reqId, tag, payload, headers);
      return;
    }
    if (FANOUT_SUBSCRIPTIONS.has(tag)) {
      this.openFanoutStream(ws, reqId, tag, payload);
      return;
    }
    if (tag === "subscribeDiscoveredLocalServers" && this.portGateway) {
      this.openDiscoveredServersStream(ws, reqId, payload);
      return;
    }
    if (KEEP_OPEN_SUBSCRIPTIONS.has(tag)) {
      ws.data.localStreams.set(reqKey, { rawId: reqId, tag, payload });
      const live = this.anyRunningSandbox();
      const bridge = live ? this.bridges.get(live.sandboxId) : undefined;
      if (bridge?.isOpen()) {
        this.forwardKeepOpenStream(bridge, ws, reqId, tag, payload, headers);
      }
      return;
    }
    if (tag === "preview.reportStatus") {
      // A desktop-run tab's navigation, for the chat's VM; never wakes a VM just for this
      const tabId = typeof (payload as { tabId?: unknown } | null)?.tabId === "string" ? (payload as { tabId: string }).tabId : "";
      const projected = tabId ? this.projectedDesktopTabs.get(tabId) : undefined;
      if (projected) {
        this.lastActiveSandboxByClient.set(ws.data.clientId, projected.sandboxId);
        sendRpcExitSuccess(ws, reqId, undefined);
        return;
      }
      const sandboxId = this.threadToSandbox.get(extractThreadId(payload) ?? "");
      const bridge = sandboxId ? this.bridges.get(sandboxId) : undefined;
      if (bridge?.isOpen() && this.state.getHubSandbox(sandboxId!)?.phase === "running") {
        this.lastActiveSandboxByClient.set(ws.data.clientId, sandboxId!);
        bridge.forwardToClient(ws, reqId, tag, payload, headers);
      } else {
        sendRpcExitSuccess(ws, reqId, undefined);
      }
      return;
    }
    if (tag === "preview.reportProfiles") {
      // Browser profiles the app knows: every VM's server browser opens tabs with them
      this.lastPreviewProfiles = payload;
      for (const bridge of this.bridges.values()) {
        if (bridge.isOpen()) void bridge.callUnary(tag, payload, 10_000);
      }
      sendRpcExitSuccess(ws, reqId, undefined);
      return;
    }
    if (tag === "server.reportClientActivity") {
      sendRpcExitSuccess(ws, reqId, undefined);
      return;
    }
    if (tag === "server.refreshProviders") {
      const forwarded = await this.forwardRefreshProviders(payload);
      if (forwarded) {
        sendRpcExitSuccess(
          ws,
          reqId,
          this.config.t3.updateProviderClis !== false
            ? { ...forwarded, providers: maskSelfUpdatingAdvisories(forwarded.providers) }
            : forwarded,
        );
        return;
      }
      const cfg = this.buildHubServerConfig();
      sendRpcExitSuccess(ws, reqId, { providers: cfg.providers ?? [] });
      return;
    }
    if (tag === "server.updateSettings") {
      await this.handleUpdateSettings(ws, reqId, payload);
      return;
    }
    if (tag === "server.getSettings") {
      const settings = this.buildHubServerConfig().settings;
      if (isFullServerSettings(settings)) {
        sendRpcExitSuccess(ws, reqId, settings);
        return;
      }
      // No harvested settings yet: fall through and ask a VM
    }
    if (tag === "server.updateServer" || tag === "server.updateServerWithProgress") {
      await this.handleServerSelfUpdate(ws, reqId, tag, (payload ?? {}) as Record<string, unknown>);
      return;
    }
    if (tag === "server.probe") {
      // Answer Hub liveness probes directly instead of forwarding to a Boat VM: a slow or busy
      // VM must never stall the Hub's probe and force T3 Desktop to drop the whole connection.
      sendRpcExitSuccess(ws, reqId, { serverTime: new Date().toISOString() });
      return;
    }

    // 2. Attachment upload URL creation (stage locally if no VM is targeted yet)
    if (tag === "attachments.createUploadUrl") {
      const upload = parseUploadRequest(payload);
      if (!upload) {
        // A T3 server rejects a payload its schema does not accept with a defect
        sendRpcExitFailure(ws, reqId, "Invalid attachments.createUploadUrl payload");
        return;
      }
      this.sweepStagedAttachments();
      const now = Date.now();
      const id = stagedAttachmentId(upload.type, upload.name);
      const uploadToken = randomToken(24);
      const expiresAt = now + ATTACHMENT_UPLOAD_URL_TTL_MS;
      this.stagedAttachments.set(id, { id, ...upload, bytes: null, createdAt: now, expiresAt });
      this.stagedUploadTokens.set(uploadToken, id);
      sendRpcExitSuccess(ws, reqId, { attachmentId: id, relativeUrl: `${ATTACHMENT_UPLOAD_ROUTE_PREFIX}${uploadToken}`, expiresAt });
      return;
    }
    if (tag === "attachments.delete") {
      // A staged upload is the Hub's own: drop it here (the client discards drafts this way)
      const attachmentId = String((payload as { attachmentId?: unknown } | null)?.attachmentId ?? "");
      if (this.stagedAttachments.has(attachmentId)) {
        // One a booting chat still has to send is kept until it reaches the VM (or the chat closes)
        if (!this.pinnedStagedAttachments.has(attachmentId)) this.dropStagedAttachment(attachmentId);
        sendRpcExitSuccess(ws, reqId, null);
        return;
      }
    }

    // 3. Thread launch -> SPAWN A FRESH BOAT VM PER CHAT!
    if (tag === "orchestration.launchThread") {
      await this.handleLaunchThread(ws, reqId, payload as Record<string, unknown>, headers);
      return;
    }

    // 4. Orchestration command dispatch (spawn on `thread.create`, else route to thread's VM)
    if (tag === "orchestration.dispatchCommand") {
      await this.handleDispatchCommand(ws, reqId, payload as Record<string, unknown>, headers);
      return;
    }

    // 4b. Lookups that name several chats: each lives on its own VM, so one VM would only answer for
    //     its own. The Hub's sidebar rows cover every chat (asleep too) without waking anything.
    if (tag === "orchestration.getThreadTitles" || tag === "orchestration.getThreadLinkMetadata") {
      sendRpcExitSuccess(ws, reqId, this.threadLookupFromShells(tag, contractThreadIds(tag, payload)));
      return;
    }

    // 5. Thread-scoped RPCs (`orchestration.subscribeThread`, `terminal.*`, etc.)
    if (THREAD_ROUTED_METHODS.has(tag) || THREAD_ROUTED_PREFIXES.some((p) => tag.startsWith(p))) {
      const tid = extractThreadId(payload);
      if (!tid) {
        sendRpcExitFailure(ws, reqId, `Missing threadId for ${tag}`);
        return;
      }
      const servable = tag === "orchestration.subscribeThread" || tag === "orchestration.getThreadProjection";
      // Until its held messages reach the VM, the chat shows them queued (the VM may already be up);
      // after a failed delivery, the Hub's view with them failed, until the user's next message
      if (servable && this.showsHeldView(tid) && this.serveSleepingThread(ws, reqId, tag, payload, tid)) return;
      if (this.parkedSandboxForThread(tid) || this.expiredThread(tid)) {
        // Reading a parked (or read-only) chat never wakes its VM
        this.serveParkedThreadRpc(ws, reqId, tag, payload, tid);
        return;
      }
      if (this.idleSleepingSandboxForThread(tid)) {
        // Nor does reading a chat whose VM sleeps: only sending it a message wakes it
        this.serveParkedThreadRpc(ws, reqId, tag, payload, tid, SLEEPING_RPC_DETAIL);
        return;
      }
      const pending = this.pendingThreads.get(tid);
      if (pending && servable) {
        this.serveLocalThread(ws, reqId, tag, payload, pending.record.projection);
        return;
      }
      if (!pending && servable && this.serveSleepingThread(ws, reqId, tag, payload, tid)) return;
      if (tag === "orchestration.getThreadFamily" && (pending || this.sleepingSandboxForThread(tid))) {
        // Opening the chat asks for its family; answer from the sidebar row instead of waiting for the VM
        const shell = this.threadShells.get(tid);
        if (shell) {
          sendRpcExitSuccess(ws, reqId, { snapshotSequence: this.state.ensureHub().sequence, threads: [this.servedShellRow(tid, shell)] });
          return;
        }
      }
      try {
        const sb = await this.resolveSandboxForThread(tid);
        const bridge = await this.ensureBridgeOpen(sb);
        // The Hub's placeholder snapshot is sequence 0: a VM must answer such a client with a full snapshot
        bridge.forwardToClient(ws, reqId, tag, tag === "orchestration.subscribeThread" ? withoutZeroCursor(payload) : payload, headers);
      } catch (err) {
        this.sendTypedFailure(ws, reqId, tag, payload, err instanceof Error ? err.message : String(err));
      }
      return;
    }

    // 6. Workspace/CWD-scoped RPCs (`vcs.*`, `git.*`, `projects.*`, `review.*`)
    if (WORKSPACE_ROUTED_PREFIXES.some((p) => tag.startsWith(p))) {
      await this.handleWorkspaceRpc(ws, reqId, tag, payload, headers);
      return;
    }

    // 7. Any other RPC that names a chat (`secrets.answerRequest`, `assets.createUrl` with
    //    `resource.threadId`, ...) goes to that chat's VM only, never to another chat's VM
    const chatThreadId = chatThreadIdOf(tag, payload);
    if (chatThreadId) {
      await this.forwardToThreadVm(ws, reqId, tag, payload, headers, chatThreadId);
      return;
    }

    // 8. Asset URLs that name no chat: an uploaded attachment, or a path under a workspace (`cwd`)
    if (tag === "assets.createUrl" && (await this.handleAssetUrlWithoutThread(ws, reqId, payload, headers))) {
      return;
    }

    // 9. Provider setup names no chat: the client's VM for that instance, never one running a turn on it
    if (
      (PROVIDER_SETUP_STREAMS.has(tag) || PROVIDER_SETUP_COMMANDS.has(tag)) &&
      (await this.routeProviderSetup(ws, reqId, tag, payload, headers))
    ) {
      return;
    }

    // 10. Generic fallback -> forward to any running VM if available, else return clean empty/error
    const live = this.anyRunningSandbox();
    if (live) {
      try {
        const bridge = await this.ensureBridgeOpen(live);
        if (PROVIDER_SETUP_STREAMS.has(tag)) {
          this.forwardProviderStream(bridge, ws, reqId, tag, payload, headers);
        } else {
          bridge.forwardToClient(ws, reqId, tag, payload, headers, this.signOutHook(tag, payload));
        }
        return;
      } catch {
        // fall through
      }
    }
    if (PROVIDER_SETUP_STREAMS.has(tag)) {
      this.serveProviderStreamLocally(ws, reqId, tag, payload);
      return;
    }
    if (PROVIDER_SETUP_COMMANDS.has(tag)) {
      const instanceId = providerInstanceIdOf(payload);
      if (instanceId) {
        // Typed, so the panel shows this text instead of a generic "Provider setup failed."
        sendRpcExitFail(ws, reqId, {
          _tag: "ProviderSetupError",
          instanceId,
          operation: tag.replace(/^provider\./, ""),
          detail: NO_VM_PROVIDER_SETUP_DETAIL,
        });
        return;
      }
    }
    if (tag === "peerLinks.list" || tag === "peerLinks.names") {
      // No VM: no linked environments to list
      sendRpcExitSuccess(ws, reqId, { links: [] });
      return;
    }
    sendRpcExitFailure(ws, reqId, `No active Boat sandbox to handle ${tag}; start a thread first.`);
  }

  private async handleLaunchThread(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    payload: Record<string, unknown>,
    headers: unknown,
  ): Promise<void> {
    try {
      const hubProjectId = String(payload.projectId ?? "");
      const threadId = typeof payload.threadId === "string" && payload.threadId ? payload.threadId : randomUUID();
      const reuse = payload.reuseExistingThread === true;

      const expired = this.expiredThread(threadId);
      if (expired) {
        this.sendTypedFailure(ws, reqId, "orchestration.launchThread", payload, expiredNoticeFor(expired, this.parkedTtlMs));
        return;
      }
      const pending = this.pendingThreads.get(threadId);
      if (pending && !reuse) {
        // The client re-sends a launch after a socket loss: answer with the thread the Hub shows
        sendRpcExitSuccess(ws, reqId, { threadId, projection: pending.record.projection, resumed: false });
        return;
      }
      if (!pending && !this.threadToSandbox.has(threadId)) {
        const projectKey = this.projectKeyFromHubId(hubProjectId);
        if (!projectKey) {
          this.sendTypedFailure(ws, reqId, "orchestration.launchThread", payload, `Unknown projectId "${hubProjectId}"`);
          return;
        }
        const input = placeholderInputFrom("launch", payload, threadId, hubProjectId);
        // Without the fields a placeholder needs, keep the awaited launch below
        if (input) {
          const limit = await this.ensureHubCapacityForLaunch();
          if (limit) {
            this.sendTypedFailure(ws, reqId, "orchestration.launchThread", payload, limit);
            return;
          }
          // A resend may have started it during the capacity wait: answer with that one
          const raced = this.pendingThreads.get(threadId);
          if (raced) {
            sendRpcExitSuccess(ws, reqId, { threadId, projection: raced.record.projection, resumed: false });
            return;
          }
          // Bound meanwhile: the awaited launch below reuses its VM
          if (!this.threadToSandbox.has(threadId)) {
            const started = this.startPendingLaunch("launch", projectKey, { ...payload, threadId }, input);
            // No `sequence`: the client then waits for the first message by id, which the placeholder holds
            sendRpcExitSuccess(ws, reqId, { threadId, projection: started.pending.record.projection, resumed: false });
            return;
          }
        }
      }

      let sb: HubSandboxRecord;
      if (reuse && (this.threadToSandbox.has(threadId) || this.pendingThreads.has(threadId))) {
        sb = await this.resolveSandboxForThread(threadId);
      } else {
        const projectKey = this.projectKeyFromHubId(hubProjectId);
        if (!projectKey) {
          sendRpcExitFailure(ws, reqId, `Unknown projectId "${hubProjectId}"`);
          return;
        }
        sb = await this.spawnSandboxForThread(projectKey, threadId);
      }

      const bridge = await this.ensureBridgeOpen(sb);
      const nextPayload = await this.replayStagedAttachmentsInPayload(sb, bridge, {
        ...payload,
        threadId,
        projectId: sb.vmProjectId,
      });

      const exit = await bridge.callUnary("orchestration.launchThread", nextPayload, 120_000);
      if (exit._tag === "Success") {
        const val = rewriteProjectIds(exit.value, sb.vmProjectId, sb.hubProjectId) as Record<string, unknown>;
        const actualTid = typeof val.threadId === "string" ? val.threadId : threadId;
        this.bindThreadToSandbox(actualTid, sb.sandboxId);
        // Extract worktreePath if created
        const proj = val.projection as { thread?: { worktreePath?: string | null } } | undefined;
        if (proj?.thread?.worktreePath) {
          this.bindWorktreeToSandbox(proj.thread.worktreePath, sb.sandboxId);
        }
        sendRpcExitSuccess(ws, reqId, { ...val, sequence: this.state.nextHubSequence() });
      } else {
        sendRpcFrame(ws, { _tag: "Exit", requestId: reqId, exit });
      }
    } catch (err) {
      this.sendTypedFailure(ws, reqId, "orchestration.launchThread", payload, err instanceof Error ? err.message : String(err));
    }
  }

  private async handleDispatchCommand(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    payload: Record<string, unknown>,
    headers: unknown,
  ): Promise<void> {
    /** A chat whose failed held messages this command cleared: its views move to the VM after it. */
    let handOffAfter: string | null = null;
    try {
      const cmdType = String(payload.type ?? "");
      if (cmdType === "thread.create") {
        const hubProjectId = String(payload.projectId ?? "");
        const threadId = String(payload.threadId ?? randomUUID());
        const projectKey = this.projectKeyFromHubId(hubProjectId);
        if (!projectKey) {
          sendRpcExitFailure(ws, reqId, `Unknown projectId "${hubProjectId}"`);
          return;
        }
        if (this.pendingThreads.has(threadId)) {
          sendRpcExitSuccess(ws, reqId, { sequence: this.state.ensureHub().sequence });
          return;
        }
        const input = this.threadToSandbox.has(threadId)
          ? null
          : placeholderInputFrom("create", payload, threadId, hubProjectId);
        if (input) {
          const limit = await this.ensureHubCapacityForLaunch();
          if (limit) {
            this.sendTypedFailure(ws, reqId, "orchestration.dispatchCommand", payload, limit);
            return;
          }
          // A resend may have started it during the capacity wait
          if (this.pendingThreads.has(threadId) || this.threadToSandbox.has(threadId)) {
            sendRpcExitSuccess(ws, reqId, { sequence: this.state.ensureHub().sequence });
            return;
          }
          const started = this.startPendingLaunch("create", projectKey, { ...payload, threadId }, input);
          sendRpcExitSuccess(ws, reqId, { sequence: started.sequence });
          return;
        }
        const sb = await this.spawnSandboxForThread(projectKey, threadId);
        const bridge = await this.ensureBridgeOpen(sb);
        const forwarded = await this.replayStagedAttachmentsInPayload(
          sb,
          bridge,
          rewriteProjectIds(payload, sb.hubProjectId, sb.vmProjectId) as Record<string, unknown>,
        );
        const exit = await bridge.callUnary("orchestration.dispatchCommand", forwarded, 60_000);
        if (exit._tag === "Success") {
          sendRpcExitSuccess(ws, reqId, { sequence: this.state.nextHubSequence() });
        } else {
          sendRpcFrame(ws, { _tag: "Exit", requestId: reqId, exit });
        }
        return;
      }

      const tid = extractThreadId(payload);
      if (!tid) {
        sendRpcExitFailure(ws, reqId, `Missing threadId for command "${cmdType}"`);
        return;
      }
      const pending = this.pendingThreads.get(tid);
      if (pending && CLOSING_COMMANDS.has(cmdType)) {
        sendRpcExitSuccess(ws, reqId, { sequence: this.cancelPendingLaunch(pending, cmdType) });
        return;
      }
      const closes = cmdType === "thread.archive" || cmdType === "thread.delete";
      // Closing a chat drops the messages it holds while its VM wakes; the close itself goes on as before
      if (closes && this.heldTurns.has(tid)) {
        // After a failed delivery its views are the Hub's: they follow the VM again once the close is sent
        if (this.heldTurns.get(tid)?.failedDelivery) handOffAfter = tid;
        this.dropHeldTurns(tid, cmdType);
      }
      if (!pending && QUEUED_RUN_COMMANDS.has(cmdType) && this.appliesToHeldTurns(cmdType, payload, tid)) {
        this.applyHeldQueueCommand(ws, reqId, cmdType, payload, tid);
        return;
      }
      if (!pending && cmdType === "run.interrupt" && this.cancelUpsizeContinue(tid)) {
        sendRpcExitSuccess(ws, reqId, { sequence: this.state.ensureHub().sequence });
        return;
      }
      if (!pending && this.holdTurnWhileWaking(ws, reqId, payload, tid)) return;
      if (!pending && TURN_COMMANDS.has(cmdType) && this.heldTurns.get(tid)?.failedDelivery) {
        // The user's next message after a failed delivery: the failed rows go, the message goes to the
        // VM as usual, then the chat's open views follow the VM's own projection again
        this.forgetHeldTurns(tid);
        handOffAfter = tid;
        console.log(`[hub] chat ${tid}: new message after a failed delivery; its view moves to the VM once it is sent`);
      }
      if (!pending && (await this.handleParkedThreadCommand(ws, reqId, cmdType, payload, tid))) return;
      if (!pending && ASLEEP_RECORDED_COMMANDS.has(cmdType) && (await this.recordCommandWhileAsleep(ws, reqId, cmdType, payload, tid))) return;
      if (closes && !pending && this.threadSandboxIsGone(tid)) {
        // Its VM record is gone (or it never had one): nothing can apply the close, so the Hub drops the chat
        sendRpcExitSuccess(ws, reqId, { sequence: this.forgetOrphanThread(tid, cmdType) });
        return;
      }
      if (BOOKKEEPING_COMMANDS.has(cmdType) && !pending && this.idleSleepingSandboxForThread(tid)) {
        // Opening a sleeping chat records a visit: answered now, kept for the VM's next wake (never starts one)
        sendRpcExitSuccess(ws, reqId, { sequence: this.state.ensureHub().sequence });
        this.holdBookkeeping(tid, payload);
        return;
      }
      if (BOOKKEEPING_COMMANDS.has(cmdType) && !this.threadVmIsUp(tid)) {
        // Answered now so opening a booting or waking chat raises no slow-request warning; the VM gets it once up
        sendRpcExitSuccess(ws, reqId, { sequence: this.state.ensureHub().sequence });
        void this.forwardWhenUp(tid, payload);
        return;
      }
      // Other commands for a booting chat wait for its VM (resolveSandboxForThread)
      const sb = await this.resolveSandboxForThread(tid);
      let bridge = closes ? await this.bridgeForClose(sb) : await this.ensureBridgeOpen(sb);
      // An agent may still work behind a lost relay: once repaired, the VM applies the close itself
      if (!bridge && (await this.repairLocalhostRelay(sb.sandboxId, "close"))) bridge = await this.bridgeForClose(sb);
      if (!bridge) {
        await this.closeUnreachableThread(ws, reqId, cmdType, payload, tid, sb);
        return;
      }
      const nextPayload = await this.replayStagedAttachmentsInPayload(
        sb,
        bridge,
        rewriteProjectIds(payload, sb.hubProjectId, sb.vmProjectId) as Record<string, unknown>,
      );
      const exit = await bridge.callUnary("orchestration.dispatchCommand", nextPayload, 60_000);
      if (exit._tag === "Success") {
        sendRpcExitSuccess(ws, reqId, { sequence: this.state.nextHubSequence() });
      } else {
        sendRpcFrame(ws, { _tag: "Exit", requestId: reqId, exit });
      }
    } catch (err) {
      this.sendTypedFailure(ws, reqId, "orchestration.dispatchCommand", payload, err instanceof Error ? err.message : String(err));
    } finally {
      if (handOffAfter) this.leaveHeldView(handOffAfter);
    }
  }

  // ── Chats answered before their VM is ready ───────────────────────────────────────────────────

  /**
   * Shows a new chat at once (shell item before the client's reply) and boots its VM in the
   * background. The spawn starts synchronously, so it counts toward the sandbox limit right away.
   */
  private startPendingLaunch(
    kind: HubPendingLaunchRecord["kind"],
    projectKey: string,
    payload: Record<string, unknown>,
    input: PlaceholderInput,
  ): { pending: PendingThreadLaunch; sequence: number } {
    const placeholder = buildPlaceholderThread(input);
    const pending = this.trackPendingLaunch({
      threadId: input.threadId,
      projectKey,
      hubProjectId: input.hubProjectId,
      kind,
      payload,
      shell: placeholder.shell,
      projection: placeholder.projection,
      phase: "booting",
      error: null,
      createdAt: input.now,
    });
    this.persistPendingLaunch(pending.record);
    this.pinStagedAttachments(payload);
    const sequence = this.state.nextHubSequence();
    this.broadcastShellItem({
      kind: "thread.updated",
      sequence,
      location: "active",
      thread: this.servedShellRow(input.threadId, placeholder.shell),
    });
    console.log(`[hub] chat ${input.threadId} answered at once; booting its VM in the background (project=${projectKey})`);
    void this.runPendingLaunch(pending);
    return { pending, sequence };
  }

  private trackPendingLaunch(record: HubPendingLaunchRecord): PendingThreadLaunch {
    let resolveReady!: (sb: HubSandboxRecord) => void;
    let rejectReady!: (err: Error) => void;
    const ready = new Promise<HubSandboxRecord>((resolve, reject) => {
      resolveReady = resolve;
      rejectReady = reject;
    });
    ready.catch(() => {});
    const pending: PendingThreadLaunch = { record, seenOnVm: false, cancelled: false, ready, resolveReady, rejectReady };
    if (record.phase === "failed") rejectReady(new Error(record.error ?? "This chat's VM failed to start"));
    this.pendingThreads.set(record.threadId, pending);
    this.setThreadShell(record.threadId, record.shell);
    return pending;
  }

  private persistPendingLaunch(record: HubPendingLaunchRecord): void {
    this.state.updateHub((h) => {
      h.pendingLaunches = { ...(h.pendingLaunches ?? {}), [record.threadId]: record };
    });
    this.pruneStagedCopies();
  }

  private forgetPendingLaunch(threadId: string): void {
    this.pendingThreads.delete(threadId);
    if (!this.state.getHub()?.pendingLaunches?.[threadId]) return;
    this.state.updateHub((h) => {
      const { [threadId]: _gone, ...rest } = h.pendingLaunches ?? {};
      if (Object.keys(rest).length > 0) h.pendingLaunches = rest;
      else delete h.pendingLaunches;
    });
    this.pruneStagedCopies();
  }

  /** After a Hub restart: failed chats stay in the sidebar, booting ones start their launch again. */
  private restorePendingLaunches(): void {
    for (const record of Object.values(this.state.getHub()?.pendingLaunches ?? {})) {
      const pending = this.trackPendingLaunch(record);
      if (record.phase === "booting") {
        console.log(`[hub] resuming the launch of chat ${record.threadId}, interrupted by a Hub restart`);
        void this.runPendingLaunch(pending);
      }
    }
  }

  /** Sandboxes that exist or are being created; an MCP or chat spawn counts from its first step. */
  private activeSandboxCount(): number {
    // A parked VM counts again from the moment its wake starts
    const live = this.state
      .listHubSandboxes()
      .filter((s) => countsTowardHubLimit(s) || (s.phase === "sleeping" && this.inFlightWakes.has(s.sandboxId))).length;
    let booting = 0;
    for (const tid of this.inFlightSpawns.keys()) {
      if (!this.threadToSandbox.has(tid)) booting++;
    }
    return live + booting;
  }

  private capacityError(): string | null {
    const max = this.config.hub?.maxSandboxes ?? 10;
    const active = this.activeSandboxCount();
    return active >= max ? `Hub sandbox limit reached (${active}/${max}). Settle or archive an existing chat first.` : null;
  }

  /** True when any open top-level thread on this sandbox is pinned in T3. */
  private isPinnedSandbox(sb: HubSandboxRecord): boolean {
    for (const tid of this.openTopLevelThreads(sb)) {
      if (this.threadShells.get(tid)?.pinnedAt != null) return true;
    }
    return false;
  }

  /** Idle-sleeping (not parked, not pinned, not waking/destroying) sandboxes ordered oldest first. */
  private archivableSleepingSandboxes(excludeSandboxId?: string): HubSandboxRecord[] {
    const ageKey = (sb: HubSandboxRecord): number => {
      const t = Date.parse(sb.sleepingSince ?? sb.lastActiveAt ?? sb.createdAt);
      return Number.isFinite(t) ? t : 0;
    };
    return this.state
      .listHubSandboxes()
      .filter(
        (sb) =>
          sb.sandboxId !== excludeSandboxId &&
          sb.phase === "sleeping" &&
          !sb.parkedAt &&
          !this.inFlightWakes.has(sb.sandboxId) &&
          !this.inFlightSleeps.has(sb.sandboxId) &&
          !this.destroyingSandboxes.has(sb.sandboxId) &&
          !this.isPinnedSandbox(sb),
      )
      .sort((a, b) => {
        const diff = ageKey(a) - ageKey(b);
        return diff !== 0 ? diff : a.sandboxId.localeCompare(b.sandboxId);
      });
  }

  /**
   * Auto-archives unpinned idle-sleeping sandboxes that have been asleep for `autoArchiveAfterMs`
   * (configured via `hub.autoArchiveAfterHours`). Returns how many sandboxes were archived.
   */
  async autoArchiveSleepingSandboxes(now = Date.now()): Promise<number> {
    if (!Number.isFinite(this.autoArchiveAfterMs) || this.autoArchiveAfterMs <= 0) return 0;
    let archived = 0;
    for (const sb of this.archivableSleepingSandboxes()) {
      const stoppedAt = Date.parse(sb.sleepingSince ?? sb.lastActiveAt ?? sb.createdAt);
      if (!Number.isFinite(stoppedAt) || now - stoppedAt < this.autoArchiveAfterMs) continue;
      const ageHrs = Math.round(((now - stoppedAt) / HOUR_MS) * 10) / 10;
      console.log(`[hub] auto-archiving idle sandbox ${sb.sandboxId} (${sb.project}) after ${ageHrs}h asleep`);
      await this.destroyHubSandbox(sb.sandboxId, "auto-archived-idle", { pull: false });
      archived++;
    }
    return archived;
  }

  /**
   * Checks Hub sandbox capacity; when `hub.autoArchiveOnLimit` is enabled and the Hub is full,
   * automatically archives the oldest unpinned sleeping sandbox(es) to make room instead of failing.
   */
  async ensureHubCapacityForLaunch(excludeSandboxId?: string): Promise<string | null> {
    const initialErr = this.capacityError();
    if (!initialErr || !this.autoArchiveOnLimit) return initialErr;
    const max = this.config.hub?.maxSandboxes ?? 10;
    while (this.capacityError() !== null) {
      const oldest = this.archivableSleepingSandboxes(excludeSandboxId)[0];
      if (!oldest) break;
      const active = this.activeSandboxCount();
      console.log(
        `[hub] hub at capacity (${active}/${max}); auto-archiving oldest sleeping sandbox ${oldest.sandboxId} (${oldest.project}) to make room`,
      );
      await this.destroyHubSandbox(oldest.sandboxId, "auto-archived-for-capacity", { pull: false });
    }
    return this.capacityError();
  }

  /** Boots the chat's VM, creates the thread there, then hands the client's streams over to it. */
  private async runPendingLaunch(pending: PendingThreadLaunch): Promise<void> {
    const { threadId, projectKey, kind } = pending.record;
    const startedAt = Date.now();
    let sb: HubSandboxRecord | null = null;
    try {
      sb = await this.spawnSandboxForThread(projectKey, threadId);
      if (pending.cancelled) return await this.discardCancelledLaunch(sb, threadId);
      const forwardStartedAt = Date.now();
      const bridge = await this.ensureBridgeOpen(sb);
      // A VM reused after a Hub restart replays the settings overlay on this connection first
      await this.settingsReplayDone(sb.sandboxId);
      // Closed while the bridge opened: the first message is never sent
      if (pending.cancelled) return await this.discardCancelledLaunch(sb, threadId);
      let exit: { _tag: "Success"; value: unknown } | { _tag: "Failure"; cause: unknown };
      if (pending.seenOnVm) {
        exit = { _tag: "Success", value: null };
      } else if (kind === "launch") {
        const payload = await this.replayStagedAttachmentsInPayload(
          sb,
          bridge,
          { ...pending.record.payload, threadId, projectId: sb.vmProjectId },
          { failLost: true },
        );
        if (pending.cancelled) return await this.discardCancelledLaunch(sb, threadId);
        exit = await bridge.callUnary("orchestration.launchThread", payload, 120_000);
      } else {
        const payload = await this.replayStagedAttachmentsInPayload(
          sb,
          bridge,
          rewriteProjectIds({ ...pending.record.payload, threadId }, sb.hubProjectId, sb.vmProjectId) as Record<string, unknown>,
          { failLost: true },
        );
        if (pending.cancelled) return await this.discardCancelledLaunch(sb, threadId);
        exit = await bridge.callUnary("orchestration.dispatchCommand", payload, 60_000);
      }
      if (exit._tag !== "Success") throw new Error(`The chat's VM could not start it: ${formatRpcFailure(exit.cause)}`);
      if (pending.cancelled) return await this.discardCancelledLaunch(sb, threadId);

      this.bindThreadToSandbox(threadId, sb.sandboxId);
      const value = rewriteProjectIds(exit.value, sb.vmProjectId, sb.hubProjectId) as {
        projection?: { thread?: { worktreePath?: string | null } };
      } | null;
      if (value?.projection?.thread?.worktreePath) this.bindWorktreeToSandbox(value.projection.thread.worktreePath, sb.sandboxId);
      this.forgetPendingLaunch(threadId);
      console.log(
        `[hub] chat ${threadId} started on ${sb.sandboxId}: forward=${Date.now() - forwardStartedAt}ms, ${Date.now() - startedAt}ms after the client's request`,
      );
      pending.resolveReady(sb);
      this.handOffLocalThreadSubs(threadId, sb);
    } catch (err) {
      if (pending.cancelled) {
        if (sb) await this.discardCancelledLaunch(sb, threadId);
        return;
      }
      this.failPendingLaunch(pending, err instanceof Error ? err.message : String(err), sb);
    }
  }

  /** Archive or delete while booting: drop the chat now; its VM is destroyed as soon as it exists. */
  private cancelPendingLaunch(pending: PendingThreadLaunch, command: string): number {
    const { threadId } = pending.record;
    pending.cancelled = true;
    for (const id of this.stagedIdsIn(pending.record.payload)) this.dropStagedAttachment(id);
    this.forgetPendingLaunch(threadId);
    this.deleteThreadShell(threadId);
    this.localThreadSubs.delete(threadId);
    pending.rejectReady(new Error("This chat was closed before its VM finished starting"));
    const sequence = this.state.nextHubSequence();
    this.broadcastShellItem({ kind: "thread.removed", sequence, location: "active", threadId });
    console.log(`[hub] chat ${threadId} closed (${command}) while ${pending.record.phase === "failed" ? "failed" : "booting"}`);
    return sequence;
  }

  private async discardCancelledLaunch(sb: HubSandboxRecord, threadId: string): Promise<void> {
    console.log(`[hub] destroying ${sb.sandboxId}: chat ${threadId} was closed while its VM booted`);
    await this.destroyHubSandbox(sb.sandboxId, "chat-closed-while-booting").catch((err) => {
      console.warn(`[hub] could not destroy ${sb.sandboxId}:`, err);
    });
  }

  /** Shows the error in the chat (setup card, run, sidebar) and destroys a VM the launch left behind. */
  private failPendingLaunch(pending: PendingThreadLaunch, message: string, sb: HubSandboxRecord | null): void {
    const { threadId } = pending.record;
    console.error(`[hub] chat ${threadId} failed to start: ${message}`);
    for (const id of this.stagedIdsIn(pending.record.payload)) this.dropStagedAttachment(id);
    const failed = failPlaceholderThread({ shell: pending.record.shell, projection: pending.record.projection }, message);
    pending.record = { ...pending.record, ...failed, phase: "failed", error: message };
    this.persistPendingLaunch(pending.record);
    // Setup card first, while the client still follows it (it stops once the run is no longer preparing)
    this.markWorktreeSetupFailed(threadId, message);
    this.setThreadShell(threadId, failed.shell);
    this.broadcastShellItem({
      kind: "thread.updated",
      sequence: this.state.nextHubSequence(),
      location: "active",
      thread: this.servedShellRow(threadId, failed.shell),
    });
    this.pushLocalThreadSnapshot(threadId, failed.projection);
    pending.rejectReady(new Error(message));

    // Unbind first: destroying a VM removes the threads bound to it, and this chat must stay
    this.threadToSandbox.delete(threadId);
    const sandboxId = sb?.sandboxId ?? null;
    if (sandboxId && this.state.getHubSandbox(sandboxId)) {
      this.state.updateHubSandbox(sandboxId, (s) => {
        s.threadIds = s.threadIds.filter((t) => t !== threadId);
      });
      void this.destroyHubSandbox(sandboxId, "chat-launch-failed").catch(() => {});
    }
  }

  private markWorktreeSetupFailed(threadId: string, message: string): void {
    const snap = this.worktreeSetupSnapshots.get(threadId);
    if (!snap || snap.phase === "failed") return;
    const now = new Date().toISOString();
    this.publishWorktreeSetup(threadId, {
      ...snap,
      phase: "failed",
      endedAt: now,
      error: message.slice(0, 1000),
      stages: snap.stages.map((stage) =>
        stage.id === "agent" || stage.status === "running"
          ? { ...stage, status: "failed", endedAt: now, detail: message.slice(0, 200), tail: [message.slice(0, 400)] }
          : stage,
      ),
      sequence: snap.sequence + 1,
    });
  }

  /** Serves a thread stream or projection read from a Hub-built projection. */
  private serveLocalThread(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    tag: string,
    payload: unknown,
    projection: Record<string, unknown> | null,
  ): void {
    if (tag === "orchestration.getThreadProjection") {
      if (projection) sendRpcExitSuccess(ws, reqId, projection);
      else this.sendTypedFailure(ws, reqId, tag, payload, "This chat's VM is asleep and the Hub has no copy of it yet.");
      return;
    }
    const tid = extractThreadId(payload)!;
    ws.data.localStreams.set(String(reqId), { rawId: reqId, tag, payload });
    const subs = this.localThreadSubs.get(tid) ?? [];
    subs.push({ ws, reqId, payload, headers: [], servedSnapshot: projection !== null });
    this.localThreadSubs.set(tid, subs);
    // Sequence 0 marks the Hub's copy: the hand-off asks the VM for a full snapshot
    const values: unknown[] = projection ? [{ kind: "snapshot", snapshotSequence: 0, projection }] : [];
    if (projection || (payload as { requestCompletionMarker?: unknown } | null)?.requestCompletionMarker) {
      values.push({ kind: "synchronized" });
    }
    if (values.length > 0) sendRpcFrame(ws, { _tag: "Chunk", requestId: reqId, values });
  }

  private liveLocalThreadSubs(threadId: string): LocalThreadSub[] {
    const subs = (this.localThreadSubs.get(threadId) ?? []).filter(
      (sub) =>
        this.clients.has(sub.ws) && sub.ws.data.localStreams.get(String(sub.reqId))?.tag === "orchestration.subscribeThread",
    );
    if (subs.length > 0) this.localThreadSubs.set(threadId, subs);
    else this.localThreadSubs.delete(threadId);
    return subs;
  }

  /**
   * Sends a newer Hub-built projection to the thread's local streams. With `onlyServed`, a stream
   * that kept the client's own copy (got only `synchronized`) is left alone, so a projection without
   * history never replaces it.
   */
  private pushLocalThreadSnapshot(threadId: string, projection: Record<string, unknown>, onlyServed = false): void {
    for (const sub of this.liveLocalThreadSubs(threadId)) {
      if (onlyServed && !sub.servedSnapshot) continue;
      sub.servedSnapshot = true;
      sendRpcFrame(sub.ws, {
        _tag: "Chunk",
        requestId: sub.reqId,
        values: [{ kind: "snapshot", snapshotSequence: 0, projection }],
      });
    }
  }

  /** Moves a thread's local streams to its VM. A stream that got the Hub's copy asks for a full snapshot. */
  private handOffLocalThreadSubs(threadId: string, sb: HubSandboxRecord): void {
    const subs = this.liveLocalThreadSubs(threadId);
    this.localThreadSubs.delete(threadId);
    if (subs.length === 0) return;
    const bridge = this.bridges.get(sb.sandboxId);
    for (const sub of subs) {
      sub.ws.data.localStreams.delete(String(sub.reqId));
      if (!bridge?.isOpen()) {
        sendRpcExitFailure(sub.ws, sub.reqId, "The chat's VM disconnected; reconnecting");
        continue;
      }
      let payload = sub.payload;
      if (sub.servedSnapshot) {
        const { afterSequence: _hubCopyCursor, ...rest } = (sub.payload ?? {}) as Record<string, unknown>;
        payload = rest;
      }
      bridge.forwardToClient(sub.ws, sub.reqId, "orchestration.subscribeThread", payload, sub.headers);
    }
  }

  /** True when the thread's VM is running (commands for it go straight through). */
  private threadVmIsUp(threadId: string): boolean {
    if (this.pendingThreads.has(threadId)) return false;
    const sbId = this.threadToSandbox.get(threadId);
    const sb = sbId ? this.state.getHubSandbox(sbId) : undefined;
    return !sb || sb.phase === "running";
  }

  /** Sends a command the Hub already answered once the thread's VM is up; dropped if it never comes up. */
  private async forwardWhenUp(threadId: string, payload: Record<string, unknown>): Promise<void> {
    try {
      const sb = await this.resolveSandboxForThread(threadId);
      const bridge = await this.ensureBridgeOpen(sb);
      const exit = await bridge.callUnary(
        "orchestration.dispatchCommand",
        rewriteProjectIds(payload, sb.hubProjectId, sb.vmProjectId),
        60_000,
      );
      if (exit._tag !== "Success") console.warn(`[hub] deferred ${String(payload.type)} for ${threadId} failed: ${formatRpcFailure(exit.cause)}`);
    } catch {
      // The chat failed, was closed, or its VM could not wake; the user sees that in the chat
    }
  }

  /**
   * Ends a request with the RPC's typed error when it has one with a message, so the app shows the
   * reason (a `Die` reads "The environment request failed.").
   */
  private sendTypedFailure(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    tag: string,
    payload: unknown,
    message: string,
  ): void {
    const p = (payload && typeof payload === "object" ? payload : {}) as Record<string, unknown>;
    const threadId = extractThreadId(p);
    const commandId = typeof p.commandId === "string" && p.commandId ? p.commandId : null;
    if ((tag === "orchestration.subscribeThread" || tag === "orchestration.getThreadProjection") && threadId) {
      sendRpcExitFail(ws, reqId, { _tag: "OrchestrationV2GetThreadProjectionError", threadId, message });
    } else if (tag === "orchestration.dispatchCommand" && commandId && typeof p.type === "string") {
      sendRpcExitFail(ws, reqId, { _tag: "OrchestrationV2DispatchCommandError", commandId, commandType: p.type, message });
    } else if (tag === "orchestration.launchThread" && commandId && typeof p.projectId === "string" && p.projectId) {
      sendRpcExitFail(ws, reqId, { _tag: "OrchestrationV2ThreadLaunchError", commandId, projectId: p.projectId, message });
    } else {
      sendRpcExitFailure(ws, reqId, message);
    }
  }

  // ── Chats whose VM is asleep ─────────────────────────────────────────────────────────────────

  /** The sleeping (or waking) sandbox a thread belongs to, if any. */
  private sleepingSandboxForThread(threadId: string): HubSandboxRecord | undefined {
    const sbId = this.threadToSandbox.get(threadId);
    const sb = sbId ? this.state.getHubSandbox(sbId) : undefined;
    if (!sb) return undefined;
    return sb.phase === "sleeping" || this.inFlightWakes.has(sb.sandboxId) ? sb : undefined;
  }

  /**
   * The VM of a chat that sleeps (or is going to sleep) and is not parked or waking. Reading such a
   * chat is answered by the Hub; only an action that needs the VM (a message, an answer) wakes it.
   */
  private idleSleepingSandboxForThread(threadId: string): HubSandboxRecord | undefined {
    const sbId = this.threadToSandbox.get(threadId);
    const sb = sbId ? this.state.getHubSandbox(sbId) : undefined;
    if (!sb || sb.parkedAt || this.inFlightWakes.has(sb.sandboxId) || this.destroyingSandboxes.has(sb.sandboxId)) return undefined;
    return sb.phase === "sleeping" || this.inFlightSleeps.has(sb.sandboxId) ? sb : undefined;
  }

  /** Keeps a bookkeeping command for a sleeping chat; a newer visit replaces an older one. */
  private holdBookkeeping(threadId: string, payload: Record<string, unknown>): void {
    let held = this.heldBookkeeping.get(threadId) ?? [];
    if (payload.type === "thread.visit") held = held.filter((p) => p.type !== "thread.visit");
    held.push(payload);
    if (held.length > MAX_HELD_BOOKKEEPING) held = held.slice(held.length - MAX_HELD_BOOKKEEPING);
    this.heldBookkeeping.set(threadId, held);
  }

  /** Sends a woken chat's held bookkeeping commands to its VM, in order. */
  private async deliverHeldBookkeeping(threadId: string, sb: HubSandboxRecord): Promise<void> {
    const held = this.heldBookkeeping.get(threadId);
    this.heldBookkeeping.delete(threadId);
    if (!held?.length) return;
    const bridge = this.bridges.get(sb.sandboxId);
    for (const payload of held) {
      if (!bridge?.isOpen()) {
        void this.forwardWhenUp(threadId, payload);
        continue;
      }
      const exit = await bridge.callUnary(
        "orchestration.dispatchCommand",
        rewriteProjectIds(payload, sb.hubProjectId, sb.vmProjectId),
        60_000,
      );
      if (exit._tag !== "Success") console.warn(`[hub] held ${String(payload.type)} for ${threadId} failed: ${formatRpcFailure(exit.cause)}`);
    }
  }

  // ── Messages sent while a chat's VM wakes ──────────────────────────────────────────────────────

  private sandboxOfThread(threadId: string): HubSandboxRecord | undefined {
    const sbId = this.threadToSandbox.get(threadId);
    return sbId ? this.state.getHubSandbox(sbId) : undefined;
  }

  /**
   * A message for a chat whose VM is asleep (idle or parked) or waking: answered at once and held,
   * shown as a queued run, while the VM wakes in the background; sent to the VM, in order with any
   * other held message, once it is up. False when the Hub does not hold it (the VM is up, the chat
   * is booting or read only, the payload is not a plain message, or a wake would be refused now:
   * then the command takes the path it always took, and fails at once with the reason).
   */
  private holdTurnWhileWaking(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    payload: Record<string, unknown>,
    threadId: string,
  ): boolean {
    if (!isQueueableMessage(payload) || this.pendingThreads.has(threadId) || this.expiredThread(threadId)) return false;
    const delivering = this.heldTurnRunners.has(threadId);
    const sb = this.sandboxOfThread(threadId);
    if (!sb || this.destroyingSandboxes.has(sb.sandboxId)) return false;
    if (!delivering) {
      const asleep = sb.phase === "sleeping" || this.inFlightSleeps.has(sb.sandboxId) || this.inFlightWakes.has(sb.sandboxId);
      if (!asleep) return false;
      if (!this.inFlightWakes.has(sb.sandboxId) && this.wakeRefusal(sb)) return false;
    }

    let record = this.heldTurns.get(threadId);
    if (record?.failedDelivery) {
      // The user's next message after a failed delivery (its VM slept since): the failed rows go
      this.forgetHeldTurns(threadId);
      record = undefined;
    }
    // The app sends a command again after a socket loss: the same message is held once
    const commandId = typeof payload.commandId === "string" ? payload.commandId : null;
    if (commandId && record?.turns.some((t) => t.status !== "failed" && t.payload.commandId === commandId)) {
      sendRpcExitSuccess(ws, reqId, { sequence: this.state.ensureHub().sequence });
      return true;
    }
    const now = new Date().toISOString();
    const turn: HeldTurn = { runId: `run_hub_${randomUUID().replace(/-/g, "")}`, payload, requestedAt: now, status: "queued" };
    record = record
      ? { ...record, sandboxId: sb.sandboxId, turns: [...record.turns, turn] }
      : { threadId, sandboxId: sb.sandboxId, turns: [turn], error: null, createdAt: now };
    this.heldTurns.set(threadId, record);
    this.persistHeldTurns(record);
    this.pinStagedAttachments(payload);
    sendRpcExitSuccess(ws, reqId, { sequence: this.state.nextHubSequence() });
    const queued = record.turns.filter((t) => t.status === "queued").length;
    console.log(`[hub] chat ${threadId}: message held as queued (${queued} queued) while ${sb.sandboxId} wakes`);
    if (!delivering) void this.deliverHeldTurns(threadId);
    this.pushHeldTurnsView(threadId);
    // Working until the VM takes it (see `servedShellRow`), not wherever its old run left it
    this.broadcastServedRow(threadId);
    return true;
  }

  /** Sends the chat's view (held messages included) to its open streams. */
  private pushHeldTurnsView(threadId: string): void {
    const sbId = this.threadToSandbox.get(threadId);
    const view = sbId ? this.sleepingThreadView(threadId, sbId) : null;
    // With no cached history, a stream that kept the client's own copy is left alone
    if (view) this.pushLocalThreadSnapshot(threadId, view, !this.readProjectionCache(threadId));
  }

  /**
   * Wakes the chat's VM, sends it the held messages in order (as the client sent them, with VM
   * project ids and staged uploads replayed), then hands the chat's streams over to it. A message
   * held meanwhile joins the queue; a failed wake marks the held messages failed.
   */
  private async deliverHeldTurns(threadId: string): Promise<void> {
    const record = this.heldTurns.get(threadId);
    if (!record || this.heldTurnRunners.has(threadId)) return;
    this.heldTurnRunners.add(threadId);
    let sb: HubSandboxRecord;
    let bridge: HubVmBridge;
    try {
      // The record may still say running while a sleep finishes
      await this.inFlightSleeps.get(record.sandboxId)?.catch(() => {});
      sb = await this.wakeHubSandbox(record.sandboxId);
      bridge = await this.ensureBridgeOpen(sb);
      await this.settingsReplayDone(sb.sandboxId);
    } catch (err) {
      this.heldTurnRunners.delete(threadId);
      this.failHeldTurns(threadId, err);
      return;
    }
    for (;;) {
      const current = this.heldTurns.get(threadId);
      // Closed meanwhile (archive, delete, VM gone): nothing more to send
      if (!current) break;
      const next = current.turns.find((t) => t.status === "queued");
      if (!next) {
        // No await from here to the hand-off, so a message held now is never left behind
        this.forgetHeldTurns(threadId);
        break;
      }
      this.heldTurnInFlight.set(threadId, next.runId);
      let outcome: HeldSendOutcome;
      try {
        outcome = await this.sendHeldTurn(threadId, sb, bridge, next);
      } finally {
        this.heldTurnInFlight.delete(threadId);
      }
      if (outcome.ok) {
        bridge = outcome.bridge;
        // Sent: never sent again (also after a Hub restart); shown until the view moves to the VM
        this.markHeldTurnSent(threadId, next.runId);
        continue;
      }
      if (outcome.closed) break;
      // The VM did not take it: it and every message after it (held until this ends) fail, visibly;
      // the view stays the Hub's
      try {
        await this.failHeldDelivery(threadId, sb, next.runId, outcome.reason);
      } finally {
        this.heldTurnRunners.delete(threadId);
      }
      return;
    }
    this.heldTurnRunners.delete(threadId);
    console.log(`[hub] chat ${threadId}: held messages sent to ${sb.sandboxId}; its streams move to the VM`);
    this.handOffLocalThreadSubs(threadId, sb);
  }

  /**
   * Sends one held message to the up VM. A transport failure (bridge down, dropped, timed out) is
   * retried with the same payload and `commandId` (T3 answers a `commandId` it already took from its
   * receipt, without running it again); a failure the VM sent is not. `closed`: the chat was closed
   * (archive, delete, VM gone) while it waited to retry.
   */
  private async sendHeldTurn(threadId: string, sb: HubSandboxRecord, bridge: HubVmBridge, turn: HeldTurn): Promise<HeldSendOutcome> {
    // Replayed once: a staged upload is gone from the Hub after it reached the VM
    let payload: Record<string, unknown> | null = null;
    let lastError = "unknown error";
    for (let attempt = 0; ; attempt++) {
      try {
        if (!bridge.isOpen()) bridge = await this.ensureBridgeOpen(sb, this.wakeBridgeTimeoutMs);
        payload ??= await this.replayStagedAttachmentsInPayload(
          sb,
          bridge,
          rewriteProjectIds(turn.payload, sb.hubProjectId, sb.vmProjectId) as Record<string, unknown>,
          { failLost: true },
        );
        const exit = await bridge.callUnary("orchestration.dispatchCommand", payload, 60_000);
        if (exit._tag === "Success") return { ok: true, bridge };
        if (!isHubTransportFailure(exit.cause)) {
          const reason = formatRpcFailure(exit.cause);
          console.warn(`[hub] held message for ${threadId} was refused by ${sb.sandboxId}: ${reason}`);
          return { ok: false, closed: false, reason: `The chat's VM refused it: ${reason}` };
        }
        lastError = formatRpcFailure(exit.cause);
      } catch (err) {
        // Not a transport failure: sending it again cannot bring the upload back
        if (err instanceof StagedAttachmentLostError) {
          console.warn(`[hub] held message for ${threadId} cannot be sent to ${sb.sandboxId}: ${err.message}`);
          return { ok: false, closed: false, reason: err.message };
        }
        lastError = redactForLog(err);
      }
      if (attempt >= this.heldTurnSendRetries) {
        console.warn(`[hub] held message for ${threadId} could not be sent to ${sb.sandboxId} after ${attempt + 1} tries: ${lastError}`);
        return { ok: false, closed: false, reason: `The chat's VM could not be reached: ${lastError}` };
      }
      console.warn(`[hub] held message for ${threadId} could not be sent to ${sb.sandboxId} (${lastError}); retrying`);
      await Bun.sleep(this.heldTurnRetryMs * 2 ** attempt);
      if (!this.heldTurns.get(threadId)?.turns.some((t) => t.runId === turn.runId)) return { ok: false, closed: true, reason: "" };
    }
  }

  /**
   * The VM did not take a held message: it and the messages after it show as failed runs with the
   * reason (never sent later). The view stays the Hub's (the VM's latest copy, so what it took shows)
   * until the user's next message, which hands it over to the VM.
   */
  private async failHeldDelivery(threadId: string, sb: HubSandboxRecord, runId: string, reason: string): Promise<void> {
    await this.refreshProjectionCache(threadId, sb);
    const record = this.heldTurns.get(threadId);
    // Closed meanwhile: nothing to show
    if (!record) return;
    let after = false;
    const turns = record.turns.map((t) => {
      if (t.runId === runId) after = true;
      if (!after || t.status === "sent") return t;
      for (const id of this.stagedIdsIn(t.payload)) this.dropStagedAttachment(id);
      return { ...t, status: "failed" as const };
    });
    const failed: HubHeldTurnsRecord = { ...record, turns, error: reason, failedDelivery: true };
    this.heldTurns.set(threadId, failed);
    this.persistHeldTurns(failed);
    const count = turns.filter((t) => t.status === "failed").length;
    console.warn(`[hub] chat ${threadId}: ${count} held message(s) failed, ${sb.sandboxId} did not take them: ${reason}`);
    this.pushHeldTurnsView(threadId);
    this.broadcastServedRow(threadId);
  }

  /** Replaces a chat's cached projection with its up VM's current one; kept as it was if the VM cannot answer. */
  private async refreshProjectionCache(threadId: string, sb: HubSandboxRecord): Promise<void> {
    const bridge = this.bridges.get(sb.sandboxId);
    if (!bridge?.isOpen()) return;
    const exit = await bridge.callUnary("orchestration.getThreadProjection", { threadId }, 5_000);
    if (exit._tag !== "Success" || !exit.value || typeof exit.value !== "object") return;
    this.storeProjectionCache(threadId, rewriteProjectIds(exit.value, sb.vmProjectId, sb.hubProjectId) as Record<string, unknown>);
  }

  /** The wake failed: the held messages show as failed runs (never sent later), with the reason. */
  private failHeldTurns(threadId: string, err: unknown): void {
    const record = this.heldTurns.get(threadId);
    if (!record) return;
    const reason = err instanceof HubWakeFailedError || err instanceof HubWakeCooldownError ? err.message : redactForLog(err);
    for (const turn of record.turns) {
      if (turn.status === "queued") for (const id of this.stagedIdsIn(turn.payload)) this.dropStagedAttachment(id);
    }
    const failed: HubHeldTurnsRecord = {
      ...record,
      error: reason,
      turns: record.turns.map((t) => (t.status === "queued" ? { ...t, status: "failed" as const } : t)),
    };
    this.heldTurns.set(threadId, failed);
    this.persistHeldTurns(failed);
    console.warn(`[hub] chat ${threadId}: held messages failed, its VM could not wake: ${reason}`);
    this.pushHeldTurnsView(threadId);
    this.broadcastServedRow(threadId);
  }

  /**
   * A queued-run command (edit, remove, "Send now", reorder, resume, promote) on a chat whose
   * messages the Hub holds: applied to the held messages, answered at once.
   */
  private applyHeldQueueCommand(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    cmdType: string,
    payload: Record<string, unknown>,
    threadId: string,
  ): void {
    const record = this.heldTurns.get(threadId)!;
    const fail = (message: string) => this.sendTypedFailure(ws, reqId, "orchestration.dispatchCommand", payload, message);
    if (cmdType === "queue.resume") {
      // Held messages are sent as soon as the VM is up; nothing holds the queue
      sendRpcExitSuccess(ws, reqId, { sequence: this.state.ensureHub().sequence });
      return;
    }
    if (cmdType === "queued-message.promote-to-steer") {
      fail("This chat's VM is still waking, so no turn is running to steer. Queued messages are sent in order once it is up.");
      return;
    }
    const runId = typeof payload.runId === "string" ? payload.runId : "";
    const turn = record.turns.find((t) => t.runId === runId);
    if (!turn || turn.status !== "queued") {
      fail(
        !turn || turn.status === "sent"
          ? "This queued message is no longer queued."
          : record.failedDelivery
            ? "This message was not sent: its chat's VM did not take it. Send it again."
            : "This message was not sent: its chat's VM could not wake. Send it again.",
      );
      return;
    }
    if (this.heldTurnInFlight.get(threadId) === runId) {
      fail("This queued message is already being sent to the chat's VM.");
      return;
    }
    const others = record.turns.filter((t) => t.runId !== runId);
    let turns = record.turns;
    if (cmdType === "queued-run.cancel") {
      for (const id of this.stagedIdsIn(turn.payload)) this.dropStagedAttachment(id);
      turns = others;
    } else if (cmdType === "queued-run.edit") {
      if (typeof payload.text !== "string") {
        fail("A queued message edit needs its text.");
        return;
      }
      const edited: Record<string, unknown> = { ...turn.payload, text: payload.text };
      if (Array.isArray(payload.attachments)) edited.attachments = payload.attachments;
      if (payload.context !== undefined) edited.context = payload.context;
      if (payload.modelSelection && typeof payload.modelSelection === "object") edited.modelSelection = payload.modelSelection;
      const kept = new Set(this.stagedIdsIn(edited));
      for (const id of this.stagedIdsIn(turn.payload)) if (!kept.has(id)) this.dropStagedAttachment(id);
      this.pinStagedAttachments(edited);
      turns = record.turns.map((t) => (t.runId === runId ? { ...t, payload: edited } : t));
    } else if (cmdType === "queued-run.start") {
      // "Send now": the first queued message is already next; another moves to the front
      const first = others.findIndex((t) => t.status === "queued" && t.runId !== this.heldTurnInFlight.get(threadId));
      turns = first < 0 ? [...others, turn] : [...others.slice(0, first), turn, ...others.slice(first)];
    } else if (cmdType === "queued-run.reorder") {
      const before = payload.beforeRunId;
      if (before === null || before === undefined) {
        turns = [...others, turn];
      } else {
        const at = others.findIndex((t) => t.runId === before && t.status === "queued" && t.runId !== this.heldTurnInFlight.get(threadId));
        if (at < 0) {
          fail("The queued message to move this one before is no longer queued.");
          return;
        }
        turns = [...others.slice(0, at), turn, ...others.slice(at)];
      }
    } else {
      fail(`${cmdType} cannot be applied while this chat's VM wakes.`);
      return;
    }
    const next = { ...record, turns };
    this.heldTurns.set(threadId, next);
    this.persistHeldTurns(next);
    sendRpcExitSuccess(ws, reqId, { sequence: this.state.nextHubSequence() });
    this.pushHeldTurnsView(threadId);
  }

  /**
   * A held message reached the VM: never sent again, and shown as sent until the chat's view moves to
   * the VM (its upload, if still staged, stays until the sweep).
   */
  private markHeldTurnSent(threadId: string, runId: string): void {
    const record = this.heldTurns.get(threadId);
    if (!record) return;
    const turn = record.turns.find((t) => t.runId === runId);
    for (const id of turn ? this.stagedIdsIn(turn.payload) : []) this.pinnedStagedAttachments.delete(id);
    const next = { ...record, turns: record.turns.map((t) => (t.runId === runId ? { ...t, status: "sent" as const } : t)) };
    this.heldTurns.set(threadId, next);
    this.persistHeldTurns(next);
  }

  /** True while the Hub answers the chat's view: its held messages are on their way, or failed to reach its up VM. */
  private showsHeldView(threadId: string): boolean {
    return this.heldTurnRunners.has(threadId) || this.heldTurns.get(threadId)?.failedDelivery === true;
  }

  /**
   * A queued-run command the Hub applies to the chat's held messages: any while they are being sent;
   * after a failed delivery (the VM is up), only one about a held message (others are the VM's).
   */
  private appliesToHeldTurns(cmdType: string, payload: Record<string, unknown>, threadId: string): boolean {
    const record = this.heldTurns.get(threadId);
    if (!record) return false;
    if (!record.failedDelivery) return true;
    if (cmdType === "queue.resume") return false;
    const runIds = [payload.runId, payload.queuedRunId, payload.beforeRunId];
    return record.turns.some((t) => runIds.includes(t.runId));
  }

  /** After the user's message cleared a failed delivery: the chat's open views follow its VM again. */
  private leaveHeldView(threadId: string): void {
    if (this.showsHeldView(threadId)) return;
    const sb = this.sandboxOfThread(threadId);
    if (!sb) return;
    if (sb.phase === "running" && !this.inFlightSleeps.has(sb.sandboxId)) this.handOffLocalThreadSubs(threadId, sb);
    else this.pushHeldTurnsView(threadId);
  }

  /** Archive or delete while the VM wakes: the held messages are dropped, never sent. */
  private dropHeldTurns(threadId: string, command: string): void {
    const record = this.heldTurns.get(threadId);
    if (!record) return;
    for (const turn of record.turns) for (const id of this.stagedIdsIn(turn.payload)) this.dropStagedAttachment(id);
    this.forgetHeldTurns(threadId);
    console.log(`[hub] chat ${threadId} closed (${command}); dropped ${record.turns.length} held message(s)`);
  }

  private forgetHeldTurns(threadId: string): void {
    this.heldTurns.delete(threadId);
    if (!this.state.getHub()?.heldTurns?.[threadId]) return;
    this.state.updateHub((h) => {
      const { [threadId]: _gone, ...rest } = h.heldTurns ?? {};
      if (Object.keys(rest).length > 0) h.heldTurns = rest;
      else delete h.heldTurns;
    });
    this.pruneStagedCopies();
  }

  private persistHeldTurns(record: HubHeldTurnsRecord): void {
    this.state.updateHub((h) => {
      h.heldTurns = { ...(h.heldTurns ?? {}), [record.threadId]: record };
    });
    this.pruneStagedCopies();
  }

  /** After a Hub restart: failed messages stay shown, queued ones resume their VM's wake and delivery (sent ones are not sent again). */
  private restoreHeldTurns(): void {
    for (const record of Object.values(this.state.getHub()?.heldTurns ?? {})) {
      if (this.threadToSandbox.get(record.threadId) !== record.sandboxId || !this.state.getHubSandbox(record.sandboxId)) {
        this.forgetHeldTurns(record.threadId);
        continue;
      }
      if (record.turns.every((t) => t.status === "sent")) {
        // Every message reached the VM before the restart: the VM's view has them
        this.forgetHeldTurns(record.threadId);
        continue;
      }
      this.heldTurns.set(record.threadId, record);
      // A failed delivery stays shown failed (never sent again) until the user's next message
      const queued = record.failedDelivery ? 0 : record.turns.filter((t) => t.status === "queued").length;
      if (queued > 0) {
        console.log(`[hub] resuming the delivery of ${queued} queued message(s) to chat ${record.threadId}, interrupted by a Hub restart`);
        void this.deliverHeldTurns(record.threadId);
      }
    }
  }

  // ── Settled chats whose VM is parked ───────────────────────────────────────────────────────────

  /** True when a VM whose chats are all settled is parked instead of deleted. */
  private parksSettledChats(): boolean {
    return this.config.boat.settleAction === "park" && this.config.boat.deleteWhen === "archived-or-settled";
  }

  /** The parked sandbox a thread belongs to, unless it is waking (then it is treated as a sleeping chat). */
  private parkedSandboxForThread(threadId: string): HubSandboxRecord | undefined {
    const sbId = this.threadToSandbox.get(threadId);
    const sb = sbId ? this.state.getHubSandbox(sbId) : undefined;
    if (!sb || sb.phase !== "sleeping" || !sb.parkedAt || this.inFlightWakes.has(sb.sandboxId)) return undefined;
    return sb;
  }

  /** A read-only settled chat whose parked VM expired. */
  private expiredThread(threadId: string): HubExpiredThreadRecord | undefined {
    return this.state.getHub()?.expiredThreads?.[threadId];
  }

  /** The VM's chats still in the active list (not archived, deleted or a subagent), besides `except`. */
  private openTopLevelThreads(sb: HubSandboxRecord, except?: string): string[] {
    return sb.threadIds.filter((tid) => tid !== except && isOpenTopLevelRow(this.threadShells.get(tid)));
  }

  /** True when `cwd` is the worktree of a chat whose VM is parked or asleep (not waking), or a read-only chat. */
  private isAsleepWorkspace(cwd: string): boolean {
    const inside = (wt: unknown) => typeof wt === "string" && wt !== "" && (cwd === wt || cwd.startsWith(`${wt}/`));
    for (const [wt, sbId] of this.worktreeToSandbox) {
      const sb = this.state.getHubSandbox(sbId);
      if (!inside(wt) || !sb || this.inFlightWakes.has(sbId)) continue;
      if (sb.phase === "sleeping" || this.inFlightSleeps.has(sbId)) return true;
    }
    for (const threadId of Object.keys(this.state.getHub()?.expiredThreads ?? {})) {
      if (inside(this.threadShells.get(threadId)?.worktreePath)) return true;
    }
    return false;
  }

  /** The Hub's view of a parked or read-only chat: its cached history (or row) with a status row. */
  private parkedThreadView(threadId: string): Record<string, unknown> | null {
    const expired = this.expiredThread(threadId);
    if (!expired) {
      const sbId = this.threadToSandbox.get(threadId);
      return sbId ? this.sleepingThreadView(threadId, sbId) : null;
    }
    const cached = this.readProjectionCache(threadId);
    const shell = this.threadShells.get(threadId);
    let base = cached ?? (shell ? projectionFromShell(shell) : null);
    if (base && wasStoppedMidRun(shell)) base = withStoppedRunProjection(base);
    return base ? withStatusNotice(base, threadId, { outcome: "updated", summary: expiredNoticeFor(expired, this.parkedTtlMs) }) : null;
  }

  /**
   * A thread-scoped read of a parked or read-only chat, answered by the Hub without waking its VM:
   * the thread from its cache (or row), the family from its row, anything else as a VM that cannot
   * serve right now (the RPC's typed error when it has one, else a defect).
   */
  private serveParkedThreadRpc(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    tag: string,
    payload: unknown,
    threadId: string,
    vmDetail: string = PARKED_RPC_DETAIL,
  ): void {
    const expired = this.expiredThread(threadId);
    const detail = expired ? expiredNoticeFor(expired, this.parkedTtlMs) : vmDetail;
    if (tag === "orchestration.subscribeThread" || tag === "orchestration.getThreadProjection") {
      // No copy of the history: a client holding its own keeps it (only `synchronized`)
      const afterSequence = (payload as { afterSequence?: unknown } | null)?.afterSequence;
      const clientHasCopy = typeof afterSequence === "number" && afterSequence > 0;
      const view =
        this.readProjectionCache(threadId) || !clientHasCopy || tag === "orchestration.getThreadProjection"
          ? this.parkedThreadView(threadId)
          : null;
      this.serveLocalThread(ws, reqId, tag, payload, view);
      return;
    }
    if (tag === "orchestration.getThreadFamily") {
      const shell = this.threadShells.get(threadId);
      if (shell) {
        sendRpcExitSuccess(ws, reqId, { snapshotSequence: this.state.ensureHub().sequence, threads: [this.servedShellRow(threadId, shell)] });
        return;
      }
    }
    this.sendTypedFailure(ws, reqId, tag, payload, detail);
  }

  /**
   * Commands for a parked or read-only chat that the Hub answers without waking its VM. Returns false
   * for the rest, which wake the VM (`resolveSandboxForThread`) and go to it.
   */
  private async handleParkedThreadCommand(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    cmdType: string,
    payload: Record<string, unknown>,
    threadId: string,
  ): Promise<boolean> {
    const closes = cmdType === "thread.archive" || cmdType === "thread.delete";
    // Already settled; a visit, pin or tag is not worth waking a parked VM for, so it is dropped
    const noop = cmdType === "thread.settle" || cmdType === "thread.auto-settle" || BOOKKEEPING_COMMANDS.has(cmdType);
    const expired = this.expiredThread(threadId);
    if (expired) {
      if (closes) sendRpcExitSuccess(ws, reqId, { sequence: this.forgetExpiredThread(threadId, cmdType) });
      else if (noop) sendRpcExitSuccess(ws, reqId, { sequence: this.state.ensureHub().sequence });
      else this.sendTypedFailure(ws, reqId, "orchestration.dispatchCommand", payload, expiredNoticeFor(expired, this.parkedTtlMs));
      return true;
    }
    const sb = this.parkedSandboxForThread(threadId);
    if (!sb) return false;
    if (closes) {
      // Another chat on this VM stays in the list: the VM must apply the command itself
      if (this.openTopLevelThreads(sb, threadId).length > 0) return false;
      console.log(`[hub] chat ${threadId} closed (${cmdType}) while parked; deleting ${sb.sandboxId} without waking it`);
      await this.destroyHubSandbox(sb.sandboxId, cmdType === "thread.archive" ? "chat-archived-while-parked" : "chat-deleted-while-parked");
      sendRpcExitSuccess(ws, reqId, { sequence: this.state.ensureHub().sequence });
      return true;
    }
    if (noop) {
      sendRpcExitSuccess(ws, reqId, { sequence: this.state.ensureHub().sequence });
      return true;
    }
    return false;
  }

  // ── Archive and settle while a chat's VM sleeps ──────────────────────────────────────────────

  /**
   * Archive or settle of a chat whose VM is asleep (idle or parked): applied to the Hub's row and
   * answered at once, queued on the sandbox record for the VM's next wake (`deliverQueuedCommands`),
   * then the close policy runs as the watchdog's `all-archived` would, without waking the VM.
   * False (the command wakes the VM as before) when the VM is not asleep or T3 might refuse it.
   */
  private async recordCommandWhileAsleep(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    cmdType: string,
    payload: Record<string, unknown>,
    threadId: string,
  ): Promise<boolean> {
    const asleep = () => this.parkedSandboxForThread(threadId) ?? this.idleSleepingSandboxForThread(threadId);
    let sb = asleep();
    if (!sb) return false;
    const inFlightSleep = this.inFlightSleeps.get(sb.sandboxId);
    if (inFlightSleep) {
      // Still going to sleep: its last rows and cached history land first
      await inFlightSleep.catch(() => {});
      sb = asleep();
      if (!sb || this.inFlightSleeps.has(sb.sandboxId)) return false;
    }
    if (cmdType === "thread.archive" && archivedWhileAsleep(sb, threadId)) {
      // The same archive sent again (a resent request): already recorded, never worth a wake
      sendRpcExitSuccess(ws, reqId, { sequence: this.state.ensureHub().sequence });
      return true;
    }
    if (this.heldTurns.has(threadId)) return false;
    const row = this.threadShells.get(threadId);
    if (asleepRecordRefusal(row, payload) !== null) return false;

    const now = new Date().toISOString();
    // A settle carries the time the user settled, not the time its VM wakes
    const queuedPayload = cmdType === "thread.settle" && typeof payload.settledAt !== "string" ? { ...payload, settledAt: now } : payload;
    const applied = applyThreadCommandToRow(row!, queuedPayload, now);
    // Visits and pins it kept for the wake go first, so the VM gets every command in the order sent
    const kept = this.heldBookkeeping.get(threadId) ?? [];
    this.heldBookkeeping.delete(threadId);
    const entries: HubQueuedCommand[] = [...kept, queuedPayload].map((p) => ({ threadId, payload: p, queuedAt: now }));
    const updated = this.state.updateHubSandbox(sb.sandboxId, (s) => {
      s.queuedCommands = [...(s.queuedCommands ?? []), ...entries];
    });
    if (applied.location === "archive") {
      this.deleteThreadShell(threadId);
      this.discardReadCache(threadId);
    } else {
      this.setThreadShell(threadId, applied.row);
    }
    this.patchCachedProjectionThread(threadId, queuedPayload, now);
    if (applied.location === "archive") {
      // What T3 sends for an archived chat (it leaves the active list), then the archive-list row older servers sent
      this.broadcastShellItem({ kind: "thread.removed", sequence: this.state.nextHubSequence(), location: "active", threadId });
    }
    const sequence = this.state.nextHubSequence();
    this.broadcastShellItem({ kind: "thread.updated", sequence, location: applied.location, thread: this.servedShellRow(threadId, applied.row) });
    sendRpcExitSuccess(ws, reqId, { sequence });
    const count = updated?.queuedCommands?.length ?? entries.length;
    const verb = cmdType === "thread.archive" ? "archived" : "settled";
    console.log(`[hub] chat ${threadId} ${verb} while ${sb.sandboxId} sleeps: recorded without waking (${count} command${count === 1 ? "" : "s"} queued)`);
    if (applied.location === "active" && this.liveLocalThreadSubs(threadId).length > 0) {
      const view = this.sleepingThreadView(threadId, sb.sandboxId);
      if (view) this.pushLocalThreadSnapshot(threadId, view, !this.readProjectionCache(threadId));
    }
    // Answered already: a failing park or delete is logged, never sent as the command's failure
    await this.closeSleepingSandboxIfDone(sb.sandboxId, `${cmdType} of ${threadId} while asleep`).catch((err) => {
      console.warn(`[hub] could not apply the close policy to ${sb.sandboxId}: ${redactForLog(err)}`);
    });
    return true;
  }

  /** The chat's cached history (served while its VM sleeps) shows the recorded command too. */
  private patchCachedProjectionThread(threadId: string, payload: Record<string, unknown>, now: string): void {
    const cached = this.readProjectionCache(threadId);
    const thread = cached?.thread;
    if (!cached || !thread || typeof thread !== "object") return;
    const applied = applyThreadCommandToRow(thread as Record<string, unknown>, payload, now);
    this.storeProjectionCache(threadId, { ...cached, thread: applied.row });
  }

  /** The row the VM reports, with the commands still queued for its chat applied (null: archived). */
  private withQueuedCommands(sandboxId: string, threadId: string, row: Record<string, unknown>): Record<string, unknown> | null {
    const queued = (this.state.getHubSandbox(sandboxId)?.queuedCommands ?? []).filter((c) => c.threadId === threadId);
    return queued.length > 0 ? overlayQueuedCommands(row, queued) : row;
  }

  /**
   * After a command recorded while the VM sleeps: when every chat on it is done, what the watchdog's
   * `all-archived` would do, without a wake. Settled-but-kept chats park it (`settleAction: park`);
   * `archiveAction: stop` leaves it asleep; otherwise it is deleted after `boat.archiveGraceSecs`
   * (an unarchive in between wakes it and keeps it), and its queued commands go with it.
   */
  private async closeSleepingSandboxIfDone(sandboxId: string, trigger: string): Promise<void> {
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb || sb.phase !== "sleeping" || this.inFlightWakes.has(sandboxId) || this.destroyingSandboxes.has(sandboxId)) return;
    const rows = sb.threadIds.map((tid) => this.threadShells.get(tid)).filter((row): row is Record<string, unknown> => !!row);
    if (vmCloseBlocker(rows, { settledIsClosed: this.config.boat.deleteWhen === "archived-or-settled" })) return;
    if (this.parksSettledChats() && this.openTopLevelThreads(sb).length > 0) {
      if (!sb.parkedAt) await this.parkHubSandbox(sandboxId, { trigger });
      return;
    }
    if (this.config.boat.archiveAction === "stop") {
      console.log(`[hub] every chat on ${sandboxId} is closed while it sleeps; it stays stopped (archiveAction: stop)`);
      return;
    }
    if (this.asleepDeleteTimers.has(sandboxId)) return;
    const graceSecs = Math.max(0, this.config.boat.archiveGraceSecs);
    console.log(`[hub] every chat on ${sandboxId} is closed while it sleeps; deleting it in ${graceSecs}s without waking it`);
    const timer = setTimeout(() => {
      this.asleepDeleteTimers.delete(sandboxId);
      void this.deleteClosedSleepingSandbox(sandboxId).catch((err) => {
        console.warn(`[hub] could not delete closed sleeping sandbox ${sandboxId}: ${redactForLog(err)}`);
      });
    }, graceSecs * 1000);
    (timer as { unref?: () => void }).unref?.();
    this.asleepDeleteTimers.set(sandboxId, timer);
  }

  /** The grace is over: deleted only if it still sleeps and every chat on it is still done. */
  private async deleteClosedSleepingSandbox(sandboxId: string): Promise<void> {
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb || sb.phase !== "sleeping" || this.inFlightWakes.has(sandboxId) || this.destroyingSandboxes.has(sandboxId)) return;
    const rows = sb.threadIds.map((tid) => this.threadShells.get(tid)).filter((row): row is Record<string, unknown> => !!row);
    if (vmCloseBlocker(rows, { settledIsClosed: this.config.boat.deleteWhen === "archived-or-settled" })) return;
    if (this.parksSettledChats() && this.openTopLevelThreads(sb).length > 0) return;
    if (this.config.boat.archiveAction === "stop") return;
    const dropped = sb.queuedCommands?.length ?? 0;
    console.log(`[hub] deleting closed sleeping sandbox ${sandboxId} (${sb.project}) without waking it; ${dropped} queued command(s) dropped`);
    await this.destroyHubSandbox(sandboxId, "chat-closed-while-asleep");
  }

  private clearAsleepDelete(sandboxId: string): void {
    const timer = this.asleepDeleteTimers.get(sandboxId);
    if (timer) clearTimeout(timer);
    this.asleepDeleteTimers.delete(sandboxId);
  }

  /**
   * Sends the commands recorded while the VM slept, oldest first, each removed once sent. A transport
   * failure (bridge down, timed out) is retried with the same `commandId` (T3 answers a command it
   * already took from its receipt); the rest stay queued if it never gets through. A command the VM
   * refuses is dropped and logged, and the VM's own rows then replace what the Hub recorded.
   */
  private deliverQueuedCommands(sandboxId: string): Promise<void> {
    const running = this.queuedDeliveries.get(sandboxId);
    if (running) return running;
    if (!this.state.getHubSandbox(sandboxId)?.queuedCommands?.length) return Promise.resolve();
    const promise = this.doDeliverQueuedCommands(sandboxId).finally(() => this.queuedDeliveries.delete(sandboxId));
    this.queuedDeliveries.set(sandboxId, promise);
    return promise;
  }

  private async doDeliverQueuedCommands(sandboxId: string): Promise<void> {
    let delivered = 0;
    let refused = 0;
    for (;;) {
      const sb = this.state.getHubSandbox(sandboxId);
      const next = sb?.queuedCommands?.[0];
      if (!sb || !next) break;
      let outcome: "sent" | "refused" | "unreachable" = "unreachable";
      let lastError = "unknown error";
      for (let attempt = 0; attempt <= this.heldTurnSendRetries; attempt++) {
        if (attempt > 0) await Bun.sleep(this.heldTurnRetryMs * 2 ** (attempt - 1));
        try {
          const bridge = await this.ensureBridgeOpen(sb, this.wakeBridgeTimeoutMs);
          const exit = await bridge.callUnary(
            "orchestration.dispatchCommand",
            rewriteProjectIds(next.payload, sb.hubProjectId, sb.vmProjectId),
            60_000,
          );
          if (exit._tag === "Success") {
            outcome = "sent";
            break;
          }
          lastError = formatRpcFailure(exit.cause);
          if (!isHubTransportFailure(exit.cause)) {
            outcome = "refused";
            break;
          }
        } catch (err) {
          lastError = redactForLog(err);
        }
      }
      if (outcome === "unreachable") {
        console.warn(
          `[hub] could not send ${sb.queuedCommands!.length} queued command(s) to ${sandboxId} (${lastError}); they stay queued for its next wake`,
        );
        break;
      }
      if (outcome === "refused") {
        refused++;
        console.warn(`[hub] queued ${String(next.payload.type)} for ${next.threadId} was refused by ${sandboxId}: ${lastError}`);
      } else {
        delivered++;
      }
      this.state.updateHubSandbox(sandboxId, (s) => {
        const rest = (s.queuedCommands ?? []).slice(1);
        if (rest.length > 0) s.queuedCommands = rest;
        else delete s.queuedCommands;
      });
    }
    if (delivered + refused > 0) {
      console.log(`[hub] delivered ${delivered} queued command(s) to ${sandboxId}${refused > 0 ? `, ${refused} refused` : ""}`);
    }
    if (refused > 0) {
      // The VM did not apply what the Hub recorded: its own rows win again
      const bridge = this.bridges.get(sandboxId);
      const rows = bridge?.isOpen() ? await bridge.readShellThreads(this.parkCheckTimeoutMs) : null;
      if (rows) this.handleVmShellItems(sandboxId, [{ kind: "snapshot", snapshot: { threads: rows } }]);
    }
  }

  /**
   * After a restart: a running VM gets what is still queued for it; a sleeping one runs the close
   * policy again (its grace timer did not survive).
   */
  private restoreQueuedCommands(): void {
    for (const sb of this.state.listHubSandboxes()) {
      const count = sb.queuedCommands?.length ?? 0;
      if (count === 0) continue;
      if (sb.phase === "running") {
        console.log(`[hub] resuming the delivery of ${count} queued command(s) to ${sb.sandboxId}, interrupted by a Hub restart`);
        void this.deliverQueuedCommands(sb.sandboxId);
      } else if (sb.phase === "sleeping") {
        void this.closeSleepingSandboxIfDone(sb.sandboxId, "Hub restart with commands queued while asleep").catch((err) => {
          console.warn(`[hub] could not apply the close policy to ${sb.sandboxId}: ${redactForLog(err)}`);
        });
      }
    }
  }

  /**
   * True when a chat (not booting) has no VM record to apply a command: bound to a record that no
   * longer exists, or not bound at all. A VM being destroyed still counts as there (it removes the chat).
   */
  private threadSandboxIsGone(threadId: string): boolean {
    if (this.inFlightSpawns.has(threadId) || this.pendingThreads.has(threadId) || this.expiredThread(threadId)) return false;
    const sandboxId = this.threadToSandbox.get(threadId);
    if (!sandboxId) return true;
    return !this.destroyingSandboxes.has(sandboxId) && !this.state.getHubSandbox(sandboxId);
  }

  /** Archive or delete of a chat whose VM record is gone: its row, streams and cached copy go. */
  private forgetOrphanThread(threadId: string, command: string): number {
    this.threadToSandbox.delete(threadId);
    this.heldBookkeeping.delete(threadId);
    this.forgetHeldTurns(threadId);
    this.recordedReads.delete(threadId);
    this.deleteThreadShell(threadId);
    this.localThreadSubs.delete(threadId);
    this.dropProjectionCache(threadId);
    const sequence = this.state.nextHubSequence();
    this.broadcastShellItem({ kind: "thread.removed", sequence, location: "active", threadId });
    console.log(`[hub] chat ${threadId} closed (${command}) with no VM left to apply it`);
    return sequence;
  }

  /**
   * The bridge a close goes through, waited on for `closeBridgeTimeoutMs` only; null when the VM
   * cannot be reached (its bridge does not open), never for a VM that answers, even with a failure.
   */
  private async bridgeForClose(sb: HubSandboxRecord): Promise<HubVmBridge | null> {
    try {
      return await this.ensureBridgeOpen(sb, this.closeBridgeTimeoutMs);
    } catch (err) {
      console.warn(`[hub] could not reach ${sb.sandboxId} to close a chat: ${redactForLog(err)}`);
      return null;
    }
  }

  /**
   * Archive or delete of a chat whose VM cannot be reached. With no other open chat on it, the Hub
   * deletes the VM (like a parked chat's close) and the chat goes with it; otherwise the close fails.
   */
  private async closeUnreachableThread(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    cmdType: string,
    payload: Record<string, unknown>,
    threadId: string,
    sb: HubSandboxRecord,
  ): Promise<void> {
    const others = this.openTopLevelThreads(this.state.getHubSandbox(sb.sandboxId) ?? sb, threadId);
    if (others.length > 0) {
      this.sendTypedFailure(
        ws,
        reqId,
        "orchestration.dispatchCommand",
        payload,
        `This chat's VM cannot be reached, and other chats still run on it. Try again in a moment.`,
      );
      return;
    }
    console.log(`[hub] chat ${threadId} closed (${cmdType}) while ${sb.sandboxId} cannot be reached; deleting the VM`);
    await this.destroyHubSandbox(
      sb.sandboxId,
      cmdType === "thread.archive" ? "chat-archived-while-unreachable" : "chat-deleted-while-unreachable",
      { pull: false },
    );
    sendRpcExitSuccess(ws, reqId, { sequence: this.state.ensureHub().sequence });
  }

  /** Archive or delete of a read-only chat: it leaves the sidebar and the Hub forgets its copy. */
  private forgetExpiredThread(threadId: string, command: string): number {
    this.state.updateHub((h) => {
      const { [threadId]: _gone, ...rest } = h.expiredThreads ?? {};
      if (Object.keys(rest).length > 0) h.expiredThreads = rest;
      else delete h.expiredThreads;
    });
    this.deleteThreadShell(threadId);
    this.localThreadSubs.delete(threadId);
    this.recordedReads.delete(threadId);
    this.dropProjectionCache(threadId);
    const sequence = this.state.nextHubSequence();
    this.broadcastShellItem({ kind: "thread.removed", sequence, location: "active", threadId });
    console.log(`[hub] read-only chat ${threadId} closed (${command})`);
    return sequence;
  }

  /**
   * Parks a VM whose chats are all settled: stopped like an idle sleep (history cached, Klav and LLM
   * credentials released), recorded with `parkedAt`, and no longer counted toward the limit. A VM
   * already asleep is only marked. Refused (the VM is left as it is) while any chat on it is live or
   * an open top-level chat is not settled (see `parkRefusal`). True when the VM ends parked.
   */
  async parkHubSandbox(sandboxId: string, request: HubParkRequest): Promise<boolean> {
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb || this.destroyingSandboxes.has(sandboxId) || this.inFlightWakes.has(sandboxId)) return false;
    const inFlightSleep = this.inFlightSleeps.get(sandboxId);
    if (inFlightSleep) {
      await inFlightSleep.catch(() => {});
      return this.parkHubSandbox(sandboxId, request);
    }
    if (sb.phase === "sleeping") {
      if (!sb.parkedAt) {
        // Asleep: only the rows the Hub kept can tell whether its chats are settled
        const refusal = this.parkRefusal(sb, request, null);
        if (refusal) {
          console.log(`[hub] not parking ${sandboxId}: ${refusal} — trigger: ${request.trigger}`);
          return false;
        }
        this.state.updateHubSandbox(sandboxId, (s) => {
          s.parkedAt = new Date().toISOString();
          s.sleepReason = parkSleepReason(request);
        });
        console.log(`[hub] parked sleeping sandbox ${sandboxId} (${sb.project}): its chats are settled — trigger: ${request.trigger}`);
        this.pushSleepingSandboxViews(sandboxId);
        await this.evictExcessParkedSandboxes(sandboxId);
      }
      return true;
    }
    if (sb.phase !== "running") return false;
    await this.sleepHubSandbox(sandboxId, { park: request });
    const after = this.state.getHubSandbox(sandboxId);
    if (after?.phase === "sleeping" && !!after.parkedAt) {
      await this.evictExcessParkedSandboxes(sandboxId);
      return true;
    }
    return false;
  }

  /**
   * Why the VM must not be parked now, or null when it may. `fresh` is what the VM lists now
   * (delegated children included); without it the Hub's rows are used, except for an MCP settle of
   * a running VM, which is refused (unknown is never all clear). The settled chat of an MCP settle
   * must be one of the VM's top-level chats: settling a delegated chat never parks its parent's VM.
   */
  private parkRefusal(sb: HubSandboxRecord, request: HubParkRequest, fresh: Array<Record<string, unknown>> | null): string | null {
    if (request.settledThreadId !== undefined && !fresh && sb.phase === "running") return "could not read its chats";
    const rows =
      fresh ?? sb.threadIds.map((tid) => this.threadShells.get(tid)).filter((row): row is Record<string, unknown> => !!row);
    const blocker = parkBlocker(rows);
    if (blocker) return `chat ${blocker.threadId} is ${blocker.reason}`;
    if (request.settledThreadId !== undefined) {
      const target = rows.find((row) => row.id === request.settledThreadId);
      if (!target) return `chat ${request.settledThreadId} is not one of its listed chats`;
      if (isChildThreadRow(target)) return `chat ${request.settledThreadId} is a delegated chat`;
    }
    return null;
  }

  /** The VM's thread rows as it lists them now, or null when its bridge is not open or does not answer in time. */
  private async readVmThreadRows(sandboxId: string): Promise<Array<Record<string, unknown>> | null> {
    const bridge = this.bridges.get(sandboxId);
    if (!bridge?.isOpen()) return null;
    return bridge.readShellThreads(this.parkCheckTimeoutMs);
  }

  /** Parked sandboxes that are neither waking nor being destroyed. */
  private liveParkedSandboxes(): HubSandboxRecord[] {
    return this.state
      .listHubSandboxes()
      .filter(
        (sb) =>
          sb.phase === "sleeping" &&
          !!sb.parkedAt &&
          !this.inFlightWakes.has(sb.sandboxId) &&
          !this.destroyingSandboxes.has(sb.sandboxId),
      );
  }

  /**
   * Turns every parked VM stopped for `parkedTtlMs` into read-only chats, then enforces
   * `maxParkedSandboxes` (retiring oldest parked VMs first). Returns how many were retired.
   */
  async expireParkedSandboxes(now = Date.now()): Promise<number> {
    let expired = 0;
    const ttlHours = this.parkedTtlMs / HOUR_MS;
    for (const sb of this.liveParkedSandboxes()) {
      // Measure from the stop, which may be an idle sleep before the park
      const stoppedAt = Date.parse(sb.sleepingSince ?? sb.parkedAt!);
      if (!Number.isFinite(stoppedAt) || now - stoppedAt < this.parkedTtlMs) continue;
      await this.expireParkedSandbox(sb.sandboxId, "parked-ttl", { ttlHours });
      expired++;
    }
    expired += await this.evictExcessParkedSandboxes();
    return expired;
  }

  /**
   * Enforces `maxParkedSandboxes` by retiring the oldest parked VMs to read-only (deleting their
   * Boat sandboxes) until the count is within the cap. Returns how many were retired.
   */
  async evictExcessParkedSandboxes(keepSandboxId?: string): Promise<number> {
    const max = this.maxParkedSandboxes;
    if (!Number.isFinite(max) || max <= 0) return 0;
    const parked = this.liveParkedSandboxes();
    if (parked.length <= max) return 0;
    const ageKey = (sb: HubSandboxRecord): number => {
      const t = Date.parse(sb.sleepingSince ?? sb.parkedAt ?? sb.createdAt);
      return Number.isFinite(t) ? t : 0;
    };
    parked.sort((a, b) => {
      if (keepSandboxId) {
        if (a.sandboxId === keepSandboxId && b.sandboxId !== keepSandboxId) return 1;
        if (b.sandboxId === keepSandboxId && a.sandboxId !== keepSandboxId) return -1;
      }
      const diff = ageKey(a) - ageKey(b);
      return diff !== 0 ? diff : a.sandboxId.localeCompare(b.sandboxId);
    });
    const excess = parked.slice(0, parked.length - max);
    let evicted = 0;
    for (const sb of excess) {
      if (this.liveParkedSandboxes().length <= max) break;
      await this.expireParkedSandbox(sb.sandboxId, "parked-limit");
      evicted++;
    }
    return evicted;
  }

  /**
   * A parked VM whose retention ended (TTL, parked-VM cap, or Boat disk expiry): its open chats stay
   * in the sidebar with their cached history, read only and without a sandbox; the Boat sandbox is deleted.
   */
  async expireParkedSandbox(
    sandboxId: string,
    reason: string,
    opts: { ttlHours?: number; duringWake?: boolean } = {},
  ): Promise<void> {
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb || this.destroyingSandboxes.has(sandboxId)) return;
    // A wake or sleep in flight settles it (a woken VM is no longer parked); the next expiry pass sees the result
    if (!opts.duringWake && (this.inFlightWakes.has(sandboxId) || this.startingWakes.has(sandboxId) || this.inFlightSleeps.has(sandboxId))) {
      return;
    }
    this.destroyingSandboxes.add(sandboxId);
    try {
      const kept = new Set(this.openTopLevelThreads(sb));
      const expiredAt = new Date().toISOString();
      console.log(
        `[hub] parked sandbox ${sandboxId} expired (${reason}); ${kept.size} chat(s) stay read only, deleting the sandbox`,
      );
      this.lifecycle.providerSessions.forgetSandbox(sandboxId);
      this.providerBook.forgetSandbox(sandboxId);
      this.providerSetupRouter.forgetSandbox(sandboxId);
      this.bridges.get(sandboxId)?.stop();
      this.bridges.delete(sandboxId);
      this.media.closeSandbox(sandboxId, MEDIA_GONE_CLOSE, "This chat's Boat VM no longer exists");
      this.invalidateSandboxNetworking(sandboxId);
      this.settingsReplays.delete(sandboxId);
      this.replayedSettings.delete(sandboxId);
      this.wakeStatus.delete(sandboxId);
      this.clearPauseRetry(sandboxId);
      this.parkCacheMisses.delete(sandboxId);
      this.unparkedAt.delete(sandboxId);

      // Recorded before the sandbox goes, so the rows are never dropped as orphans
      this.state.updateHub((h) => {
        const records = { ...(h.expiredThreads ?? {}) };
        for (const threadId of kept) {
          records[threadId] = {
            threadId,
            project: sb.project,
            hubProjectId: sb.hubProjectId,
            sandboxId,
            parkedAt: sb.parkedAt ?? null,
            expiredAt,
            reason,
            ...(opts.ttlHours !== undefined ? { ttlHours: opts.ttlHours } : {}),
          };
        }
        if (Object.keys(records).length > 0) h.expiredThreads = records;
      });
      this.state.removeHubSandbox(sandboxId);
      this.mcp.recordThreadsDestroyed([...sb.threadIds], `parked-expired-${reason}`);
      for (const threadId of sb.threadIds) {
        // A chat moved to another VM keeps that route
        if (this.threadToSandbox.has(threadId) && this.threadToSandbox.get(threadId) !== sandboxId) continue;
        this.threadToSandbox.delete(threadId);
        this.heldBookkeeping.delete(threadId);
        this.forgetHeldTurns(threadId);
        this.recordedReads.delete(threadId);
        if (kept.has(threadId)) continue;
        this.deleteThreadShell(threadId);
        this.localThreadSubs.delete(threadId);
        this.dropProjectionCache(threadId);
        this.broadcastShellItem({ kind: "thread.removed", sequence: this.state.nextHubSequence(), location: "active", threadId });
      }
      for (const wt of sb.worktreePaths) this.worktreeToSandbox.delete(wt);
      for (const [attachmentId, owner] of this.attachmentToSandbox) {
        if (owner === sandboxId) this.attachmentToSandbox.delete(attachmentId);
      }
      for (const threadId of kept) {
        const view = this.parkedThreadView(threadId);
        if (view) this.pushLocalThreadSnapshot(threadId, view, !this.readProjectionCache(threadId));
      }

      const klavAgent = sb.klavAgentName;
      if (klavAgent && this.klav) {
        await this.klav.revokeForSandbox(klavAgent).catch((err) => {
          console.warn(`[hub] Klav revoke failed for ${klavAgent}: ${redactForLog(err)}`);
        });
      }
      // No named snapshot: the chat's history is the Hub's cached copy
      this.state.queueDelete(sandboxId, `hub:parked-expired:${reason}`, klavAgent);
      await this.boat.delete(sandboxId).catch((err) => {
        console.warn(`[hub] delete of expired parked sandbox ${sandboxId} failed (queued for reaper): ${redactForLog(err)}`);
      });
    } finally {
      this.destroyingSandboxes.delete(sandboxId);
    }
  }

  /** Pushes this sandbox's current sleeping/scaling view to open local thread streams and wakes MCP waiters. */
  private pushSleepingSandboxViews(sandboxId: string): void {
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb) return;
    for (const threadId of sb.threadIds) {
      this.mcp.notifyThreadChanged(threadId);
      if (this.liveLocalThreadSubs(threadId).length === 0) continue;
      const view = this.sleepingThreadView(threadId, sandboxId);
      if (view) this.pushLocalThreadSnapshot(threadId, view, !this.readProjectionCache(threadId));
    }
  }

  /** `delivering`: the chat's held messages are on their way (its VM is waking, or up and taking them). */
  private sleepNotice(sandboxId: string, delivering = false): StatusNotice {
    const upsize = this.upsizeProgress.get(sandboxId);
    if (upsize) {
      return {
        outcome: "updated",
        summary: `Scaling this chat's VM from ${upsize.fromSize} to ${upsize.toSize}…`,
        detail: `Trigger: ${upsize.trigger}. The same disk, worktree, and chat history will resume automatically.`,
      };
    }
    // After a Hub restart only the stored failure is left
    const stored = this.state.getHubSandbox(sandboxId)?.wakeFailure;
    const status: WakeStatus | undefined =
      this.wakeStatus.get(sandboxId) ??
      (stored ? { phase: "failed", error: stored.reason, retryAfter: stored.retryAfter } : undefined);
    if (status?.phase === "waking" || (delivering && status?.phase !== "failed")) {
      return { outcome: "updated", summary: WAKING_NOTICE };
    }
    if (status?.phase === "failed") {
      const coolingDown = status.retryAfter !== null && Date.parse(status.retryAfter) > Date.now();
      const parked = !!this.state.getHubSandbox(sandboxId)?.parkedAt;
      return {
        outcome: "failed",
        summary: coolingDown
          ? `This chat's VM could not wake. The next try is allowed after ${status.retryAfter}; send a message then.`
          : parked
            ? "This chat's VM could not wake. Send a message or unsettle it to retry."
            : "This chat's VM could not wake. Send a message to retry.",
        detail: status.error,
      };
    }
    const sb = this.state.getHubSandbox(sandboxId);
    if (sb?.parkedAt) {
      return { outcome: "updated", summary: PARKED_NOTICE, ...(sb.sleepReason ? { detail: sb.sleepReason } : {}) };
    }
    return { outcome: "updated", summary: SLEEPING_NOTICE, ...(sb?.sleepReason ? { detail: sb.sleepReason } : {}) };
  }

  /**
   * The Hub's view of a sleeping chat: its cached projection (or its sidebar row), the messages it
   * holds for the VM as queued (or failed) runs, and a status row.
   */
  /** True while a chat's VM is stopped (asleep, parked or waking) or gone (a read-only chat). */
  private vmIsStopped(threadId: string): boolean {
    if (this.expiredThread(threadId)) return true;
    const sbId = this.threadToSandbox.get(threadId);
    return (sbId ? this.state.getHubSandbox(sbId) : undefined)?.phase === "sleeping";
  }

  /** `getThreadTitles` / `getThreadLinkMetadata` answered from sidebar rows; unknown chats are omitted, as T3 does. */
  private threadLookupFromShells(tag: string, threadIds: readonly string[]): Record<string, unknown> {
    const out: Record<string, unknown> = {};
    for (const tid of threadIds) {
      const row = this.threadShells.get(tid);
      if (!row || typeof row.title !== "string") continue;
      out[tid] =
        tag === "orchestration.getThreadTitles"
          ? row.title
          : { title: row.title, projectId: typeof row.projectId === "string" ? row.projectId : null };
    }
    return out;
  }

  /**
   * A chat's sidebar row as the Hub serves it. A run its stopped VM was in the middle of is shown
   * ended, as the VM itself shows it once it wakes (T3 restarts and the run is dead), so the app sends
   * a new message instead of waiting on a turn that will never finish. A chat launched over a peer
   * link with `delegatedFrom` carries that provenance so T3 nests it under its parent in the sidebar.
   * The stored row is unchanged so parking and close guards keep treating the VM's top-level chat as
   * its own (not a sub-thread of another chat on the same VM).
   */
  private servedShellRow(threadId: string, row: Record<string, unknown>): Record<string, unknown> {
    let base = this.vmIsStopped(threadId) && wasStoppedMidRun(row) ? withStoppedRunShell(row) : row;
    // A turn starts as soon as the VM is up (also in the window after it is, before the VM takes it):
    // shown preparing, so T3 keeps the chat in Working instead of moving it to the top as an ended run
    if (!isLiveThreadRow(base)) {
      const resumes = this.resumesOnWake(threadId);
      if (resumes) base = withPreparingShell(base, resumes.runId);
    }
    if (base.delegatedFrom !== undefined) return base;
    const delegatedFrom = this.state.getHub()?.threadLinkOrigins?.[threadId]?.delegatedFrom;
    return delegatedFrom ? { ...base, delegatedFrom } : base;
  }

  /**
   * Whether the Hub starts a turn on the chat as soon as its VM is up: an upsize continues it, or the
   * Hub holds a message for it that is on its way (not one a failed wake or delivery left failed).
   * `runId`: the held message's run, for a chat that never ran.
   */
  private resumesOnWake(threadId: string): { runId: string | null } | null {
    const sbId = this.threadToSandbox.get(threadId);
    if (sbId && this.upsizeProgress.get(sbId)?.continueThreadIds.has(threadId)) return { runId: null };
    const held = this.heldTurns.get(threadId);
    if (!held || held.failedDelivery) return null;
    const turn = held.turns.find((t) => t.status === "queued" || t.status === "sent");
    return turn ? { runId: turn.runId } : null;
  }

  /** The chat's sidebar row as served now, to every client and MCP waiter (after what `servedShellRow` shows changed). */
  private broadcastServedRow(threadId: string): void {
    this.mcp.notifyThreadChanged(threadId);
    const row = this.threadShells.get(threadId);
    if (!row || row.archivedAt != null || row.deletedAt != null) return;
    this.broadcastShellItem({
      kind: "thread.updated",
      sequence: this.state.nextHubSequence(),
      location: "active",
      thread: this.servedShellRow(threadId, row),
    });
  }

  /** After a VM stopped: chats it stopped mid-run are shown ended, in the sidebar and in open views. */
  announceStoppedRuns(sandboxId: string): void {
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb || sb.phase !== "sleeping") return;
    for (const threadId of sb.threadIds) {
      const row = this.threadShells.get(threadId);
      if (!row || !wasStoppedMidRun(row)) continue;
      const shown = this.servedShellRow(threadId, row);
      console.log(`[hub] chat ${threadId} was mid-run when ${sandboxId} stopped; shown ${shown.status} until its VM wakes`);
      this.broadcastShellItem({ kind: "thread.updated", sequence: this.state.nextHubSequence(), location: "active", thread: shown });
      this.pushHeldTurnsView(threadId);
      this.mcp.notifyThreadChanged(threadId);
    }
  }

  private sleepingThreadView(threadId: string, sandboxId: string): Record<string, unknown> | null {
    const cached = this.readProjectionCache(threadId);
    const shell = this.threadShells.get(threadId);
    let base = cached ?? (shell ? projectionFromShell(shell) : null);
    if (!base) return null;
    // Beneath the held messages: their queued runs are the Hub's own. A run an upsize continues shows
    // preparing, as its sidebar row (`servedShellRow`)
    if (this.vmIsStopped(threadId) && wasStoppedMidRun(shell)) {
      const continues = this.upsizeProgress.get(sandboxId)?.continueThreadIds.has(threadId);
      base = continues ? withPreparingRunProjection(base) : withStoppedRunProjection(base);
    }
    const held = this.heldTurns.get(threadId);
    if (held) base = withHeldTurns(base, threadId, held.turns);
    const notice: StatusNotice =
      held?.failedDelivery && this.wakeStatus.get(sandboxId)?.phase !== "waking"
        ? { outcome: "failed", summary: DELIVERY_FAILED_NOTICE, ...(held.error ? { detail: held.error } : {}) }
        : this.sleepNotice(sandboxId, this.heldTurnRunners.has(threadId));
    return withStatusNotice(base, threadId, notice);
  }

  /**
   * Serves a waking chat's thread view at once; the stream moves to the VM once it is up. Never starts
   * a wake. False when the Hub knows nothing of the thread (then the request waits for the wake).
   */
  private serveSleepingThread(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    tag: string,
    payload: unknown,
    threadId: string,
  ): boolean {
    const sb = this.sleepingSandboxForThread(threadId) ?? (this.showsHeldView(threadId) ? this.sandboxOfThread(threadId) : undefined);
    if (!sb) return false;
    let view: Record<string, unknown> | null = null;
    if (this.readProjectionCache(threadId)) {
      view = this.sleepingThreadView(threadId, sb.sandboxId);
    } else {
      // No copy of the history: a client holding its own keeps it (only `synchronized`); one with
      // nothing gets the sidebar row with the status, so it never stays on "Syncing messages..."
      const afterSequence = (payload as { afterSequence?: unknown } | null)?.afterSequence;
      const clientHasCopy = typeof afterSequence === "number" && afterSequence > 0;
      if (!clientHasCopy || tag === "orchestration.getThreadProjection") view = this.sleepingThreadView(threadId, sb.sandboxId);
      if (!view && !clientHasCopy) return false;
    }
    this.serveLocalThread(ws, reqId, tag, payload, view);
    return true;
  }

  /** Wake start, success and failure: update what sleeping chats show, and hand them over on success. */
  private onWakeStatus(sandboxId: string, status: WakeStatus | null): void {
    const sb = this.state.getHubSandbox(sandboxId);
    if (status && sb) this.wakeStatus.set(sandboxId, status);
    else this.wakeStatus.delete(sandboxId);
    if (!sb) return;
    if (!status) this.handOffLocalVcsStreams(sandboxId);
    for (const threadId of sb.threadIds) {
      if (!status) {
        // The VM answers from now on: its panels' copy goes, and their streams move to it
        this.discardReadCache(threadId);
        void this.deliverHeldBookkeeping(threadId, sb);
        // A chat with held messages moves once they reach the VM (`deliverHeldTurns`)
        if (this.heldTurnRunners.has(threadId)) continue;
        // Messages a failed wake left failed: the VM's own view replaces them
        this.forgetHeldTurns(threadId);
        this.handOffLocalThreadSubs(threadId, sb);
        continue;
      }
      const subs = this.liveLocalThreadSubs(threadId);
      if (subs.length === 0) continue;
      const view = this.sleepingThreadView(threadId, sandboxId);
      if (view) this.pushLocalThreadSnapshot(threadId, view, !this.readProjectionCache(threadId));
    }
  }

  private projectionCacheFile(threadId: string): string {
    return join(this.config.stateDir, "hub-thread-cache", `${encodeURIComponent(threadId)}.json`);
  }

  private readProjectionCache(threadId: string): Record<string, unknown> | null {
    const hit = this.projectionCache.get(threadId);
    if (hit) return hit;
    const file = this.projectionCacheFile(threadId);
    if (!existsSync(file)) return null;
    try {
      const projection = JSON.parse(readFileSync(file, "utf8")) as Record<string, unknown>;
      this.projectionCache.set(threadId, projection);
      return projection;
    } catch {
      return null;
    }
  }

  /**
   * Before a VM sleeps: keep a copy of each of its threads, so the Hub can show them while it sleeps,
   * with what their panels showed (git status, diff, refs, attachments). Bounded by `sleepCacheTimeoutMs`.
   */
  private async cacheThreadProjections(sb: HubSandboxRecord): Promise<void> {
    const bridge = this.bridges.get(sb.sandboxId);
    if (!bridge?.isOpen()) return;
    const deadline = Date.now() + this.sleepCacheTimeoutMs;
    await Promise.all(
      sb.threadIds.map(async (threadId) => {
        // Replaced at every sleep: whatever the last one kept is older than what the VM answers now
        this.readStore.discard(threadId);
        const exit = await bridge.callUnary("orchestration.getThreadProjection", { threadId }, remainingMs(deadline));
        if (exit._tag !== "Success" || !exit.value || typeof exit.value !== "object") {
          // An older copy must never replace the newer one the client holds
          this.dropProjectionCache(threadId);
          return;
        }
        const projection = rewriteProjectIds(exit.value, sb.vmProjectId, sb.hubProjectId) as Record<string, unknown>;
        this.storeProjectionCache(threadId, projection);
        await this.cacheThreadReads(sb, bridge, threadId, projection, deadline).catch((err) => {
          console.warn(`[hub] could not cache the panels of thread ${threadId}:`, err instanceof Error ? err.message : err);
          this.readStore.discard(threadId);
        });
      }),
    );
  }

  /** Keeps a copy of a chat's projection (Hub project ids) for when the Hub answers its view. */
  private storeProjectionCache(threadId: string, projection: Record<string, unknown>): void {
    this.projectionCache.set(threadId, projection);
    try {
      const file = this.projectionCacheFile(threadId);
      mkdirSync(join(this.config.stateDir, "hub-thread-cache"), { recursive: true, mode: 0o700 });
      writeFileSync(file, JSON.stringify(projection), { mode: 0o600 });
    } catch (err) {
      console.warn(`[hub] could not save thread ${threadId} for its sleeping VM:`, err instanceof Error ? err.message : err);
    }
  }

  private dropProjectionCache(threadId: string): void {
    this.projectionCache.delete(threadId);
    rmSync(this.projectionCacheFile(threadId), { force: true });
    this.discardReadCache(threadId);
  }

  // ── What a sleeping chat's panels showed ───────────────────────────────────────────────────────

  /** A chat's cached reads and attachments go (its VM answers again, or the chat is gone). */
  private discardReadCache(threadId: string): void {
    this.readStore.discard(threadId);
    for (const [token, entry] of this.cachedAssetTokens) if (entry.threadId === threadId) this.cachedAssetTokens.delete(token);
  }

  /** The chat whose worktree holds `cwd` (the deepest one), among chats the Hub knows. */
  private threadForWorktree(cwd: string): string | null {
    let best: { threadId: string; length: number } | null = null;
    for (const [threadId, row] of this.threadShells) {
      const wt = row.worktreePath;
      if (typeof wt !== "string" || wt === "" || (cwd !== wt && !cwd.startsWith(`${wt}/`))) continue;
      if (!this.threadToSandbox.has(threadId) && !this.expiredThread(threadId)) continue;
      if (!best || wt.length > best.length) best = { threadId, length: wt.length };
    }
    return best?.threadId ?? null;
  }

  /** The chat a workspace request is for: the one it names, else the one whose worktree it reads. */
  private threadForWorkspaceRpc(tid: string | null, cwd: string | null): string | null {
    if (tid && (this.threadToSandbox.has(tid) || this.expiredThread(tid))) return tid;
    return cwd ? this.threadForWorktree(cwd) : null;
  }

  /** Remembers a read the app made of a chat on its running VM, to ask again when the VM sleeps. */
  private recordRead(threadId: string, tag: string, payload: unknown): void {
    if (!CACHED_READ_TAGS.has(tag)) return;
    let reads = this.recordedReads.get(threadId);
    if (!reads) {
      reads = new Map();
      this.recordedReads.set(threadId, reads);
    }
    const key = readKey(tag, payload);
    reads.delete(key);
    reads.set(key, { tag, payload: recordedPayload(tag, payload) });
    const sameTag = [...reads].filter(([, r]) => r.tag === tag).map(([k]) => k);
    for (const old of sameTag.slice(0, Math.max(0, sameTag.length - MAX_RECORDED_READS_PER_TAG))) reads.delete(old);
  }

  /** True while a chat is answered from its cache: its VM sleeps or is parked (not waking), or the chat is read only. */
  private servesCachedReads(threadId: string): boolean {
    if (this.expiredThread(threadId)) return true;
    const sbId = this.threadToSandbox.get(threadId);
    const sb = sbId ? this.state.getHubSandbox(sbId) : undefined;
    return !!sb && sb.phase === "sleeping" && !this.inFlightWakes.has(sb.sandboxId) && !this.destroyingSandboxes.has(sb.sandboxId);
  }

  private logCacheSkipOnce(threadId: string, what: string, detail: string): void {
    const key = `${threadId} ${what}`;
    if (this.loggedCacheSkips.has(key)) return;
    this.loggedCacheSkips.add(key);
    console.warn(`[hub] not caching ${what} of thread ${threadId} for its sleeping VM: ${detail}`);
  }

  /** Asks the VM again for each read the chat's app made, and copies the attachments its history shows. */
  private async cacheThreadReads(
    sb: HubSandboxRecord,
    bridge: HubVmBridge,
    threadId: string,
    projection: Record<string, unknown>,
    deadline: number,
  ): Promise<void> {
    const recorded = [...(this.recordedReads.get(threadId)?.entries() ?? [])];
    const reads: ThreadReads = { savedAt: Date.now(), entries: {}, attachments: {} };
    await Promise.all([
      ...recorded.map(async ([key, read]) => {
        const value = await this.askVmForRead(sb, bridge, read.tag, read.payload, deadline);
        if (value === undefined) return;
        const bytes = Buffer.byteLength(JSON.stringify(value));
        if (bytes > this.maxCachedReadBytes) {
          this.logCacheSkipOnce(threadId, key, `${bytes} bytes is over the ${this.maxCachedReadBytes}-byte cap`);
          return;
        }
        reads.entries[key] = { tag: read.tag, value };
      }),
      this.cacheThreadAttachments(sb, bridge, threadId, projection, deadline, reads),
    ]);
    // A chat closed or woken meanwhile keeps nothing
    if (!this.threadToSandbox.has(threadId) || this.inFlightWakes.has(sb.sandboxId)) {
      this.readStore.discard(threadId);
      return;
    }
    if (Object.keys(reads.entries).length === 0 && Object.keys(reads.attachments).length === 0) {
      this.readStore.discard(threadId);
      return;
    }
    this.readStore.save(threadId, reads);
  }

  /** One read, answered by the VM now (a stream's first standalone value); undefined if it fails or times out. */
  private askVmForRead(
    sb: HubSandboxRecord,
    bridge: HubVmBridge,
    tag: string,
    payload: Record<string, unknown>,
    deadline: number,
  ): Promise<unknown> {
    const vmPayload = rewriteProjectIds(replayPayload(tag, payload), sb.hubProjectId, sb.vmProjectId);
    const toHub = (value: unknown) => rewriteProjectIds(value, sb.vmProjectId, sb.hubProjectId);
    if (!CACHED_READ_STREAMS.has(tag)) {
      return bridge
        .callUnary(tag, vmPayload, remainingMs(deadline))
        .then((exit) => (exit._tag === "Success" && exit.value !== undefined ? toHub(exit.value) : undefined));
    }
    return new Promise((resolve) => {
      let done = false;
      let upReqId = "";
      const finish = (value: unknown) => {
        if (done) return;
        done = true;
        clearTimeout(timer);
        resolve(value);
      };
      const timer = setTimeout(() => {
        bridge.sendInterrupt(upReqId);
        finish(undefined);
      }, remainingMs(deadline));
      upReqId = bridge.openStream(
        tag,
        vmPayload,
        (values) => {
          if (done) return;
          const value = [...values].reverse().find((v) => isStandaloneStreamValue(tag, v));
          if (value === undefined) return;
          bridge.sendInterrupt(upReqId);
          finish(toHub(value));
        },
        () => finish(undefined),
      );
    });
  }

  /** Copies the attachments a chat's history shows, up to `maxCachedAssetBytes` for the chat. */
  private async cacheThreadAttachments(
    sb: HubSandboxRecord,
    bridge: HubVmBridge,
    threadId: string,
    projection: Record<string, unknown>,
    deadline: number,
    reads: ThreadReads,
  ): Promise<void> {
    let budget = this.maxCachedAssetBytes;
    for (const att of attachmentsIn(projection)) {
      if (remainingMs(deadline) <= 1) return;
      if (att.sizeBytes > budget) {
        this.logCacheSkipOnce(threadId, `attachment ${att.id}`, `${att.sizeBytes} bytes is over what is left of the ${this.maxCachedAssetBytes}-byte cap`);
        continue;
      }
      const resource = { _tag: "attachment", attachmentId: att.id };
      const exit = await bridge.callUnary("assets.createUrl", { resource }, remainingMs(deadline));
      const relativeUrl = exit._tag === "Success" ? (exit.value as { relativeUrl?: unknown } | null)?.relativeUrl : undefined;
      if (typeof relativeUrl !== "string" || !relativeUrl.startsWith("/")) continue;
      const live = this.state.getHubSandbox(sb.sandboxId) ?? sb;
      const bytes = await fetchCapped(`${live.upstreamUrl}${relativeUrl}`, live.upstreamHeaders ?? {}, budget, remainingMs(deadline)).catch(
        () => null,
      );
      if (bytes === "over") {
        this.logCacheSkipOnce(threadId, `attachment ${att.id}`, `it is over what is left of the ${this.maxCachedAssetBytes}-byte cap`);
        continue;
      }
      if (!bytes) continue;
      budget -= bytes.byteLength;
      const file = this.readStore.writeAsset(threadId, att.id, bytes);
      reads.attachments[att.id] = { name: att.name, mimeType: att.mimeType, file };
    }
  }

  /**
   * Answers a workspace read for a sleeping chat from its cache: a stream gets the cached value and
   * stays open. False when nothing is cached for this request.
   */
  private serveCachedRead(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    tag: string,
    payload: unknown,
    threadId: string,
  ): boolean {
    if (!CACHED_READ_TAGS.has(tag) || !this.servesCachedReads(threadId)) return false;
    const hit = this.readStore.get(threadId)?.entries[readKey(tag, payload)];
    if (!hit || hit.tag !== tag) return false;
    if (CACHED_READ_STREAMS.has(tag)) {
      ws.data.localStreams.set(String(reqId), { rawId: reqId, tag, payload });
      sendRpcFrame(ws, { _tag: "Chunk", requestId: reqId, values: [hit.value] });
      return true;
    }
    sendRpcExitSuccess(ws, reqId, hit.value);
    return true;
  }

  /** A signed URL for an attachment a sleeping chat's cache holds, served like a staged upload; false if none. */
  private serveCachedAttachmentUrl(ws: ServerWebSocket<HubWsData>, reqId: string | number, attachmentId: string): boolean {
    const threadId = this.readStore.attachmentOwner(attachmentId);
    if (!threadId || !this.servesCachedReads(threadId)) return false;
    const asset = this.readStore.get(threadId)?.attachments[attachmentId];
    if (!asset || !existsSync(this.readStore.assetPath(threadId, asset))) return false;
    const now = Date.now();
    for (const [token, entry] of this.cachedAssetTokens) if (entry.expiresAt <= now) this.cachedAssetTokens.delete(token);
    const token = randomToken(24);
    const expiresAt = now + ATTACHMENT_UPLOAD_URL_TTL_MS;
    this.cachedAssetTokens.set(token, { threadId, attachmentId, expiresAt });
    sendRpcExitSuccess(ws, reqId, { relativeUrl: `/api/assets/${token}/${encodeURIComponent(asset.name)}`, expiresAt });
    return true;
  }

  /** The cached attachment an asset URL token names, while its chat still sleeps. */
  private cachedAssetForToken(token: string): { asset: CachedAsset; path: string } | null {
    const entry = this.cachedAssetTokens.get(token);
    if (!entry) return null;
    if (entry.expiresAt <= Date.now()) {
      this.cachedAssetTokens.delete(token);
      return null;
    }
    const asset = this.readStore.get(entry.threadId)?.attachments[entry.attachmentId];
    if (!asset) return null;
    const path = this.readStore.assetPath(entry.threadId, asset);
    return existsSync(path) ? { asset, path } : null;
  }

  /**
   * Moves the VCS streams the Hub kept open for a VM's worktrees (it slept, or was not up) to that VM,
   * so a panel fed from the cache follows the live VM again.
   */
  private handOffLocalVcsStreams(sandboxId: string): void {
    const sb = this.state.getHubSandbox(sandboxId);
    const bridge = this.bridges.get(sandboxId);
    if (!sb || sb.phase !== "running" || !bridge?.isOpen()) return;
    const ownsCwd = (cwd: string) => {
      for (const [wt, sbId] of this.worktreeToSandbox) {
        if (sbId === sandboxId && wt !== "" && (cwd === wt || cwd.startsWith(`${wt}/`))) return true;
      }
      return false;
    };
    for (const client of this.clients) {
      for (const [key, sub] of client.data.localStreams) {
        if (sub.tag !== "subscribeVcsStatus" && sub.tag !== "subscribeVcsBranch") continue;
        const cwd = (sub.payload as { cwd?: unknown } | undefined)?.cwd;
        if (typeof cwd !== "string" || !ownsCwd(cwd)) continue;
        client.data.localStreams.delete(key);
        bridge.forwardToClient(client, sub.rawId, sub.tag, sub.payload, []);
        const chat = this.threadForWorktree(cwd);
        if (chat && this.threadToSandbox.get(chat) === sandboxId) this.recordRead(chat, sub.tag, sub.payload);
      }
    }
  }

  private async handleWorkspaceRpc(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    tag: string,
    payload: unknown,
    headers: unknown,
  ): Promise<void> {
    const obj = (payload && typeof payload === "object" ? payload : {}) as Record<string, unknown>;
    const tid = extractThreadId(obj);
    const cwd = typeof obj.cwd === "string" ? obj.cwd : typeof obj.workspaceRoot === "string" ? obj.workspaceRoot : null;
    const hubProjId = typeof obj.projectId === "string" ? obj.projectId : null;

    let sb: HubSandboxRecord | undefined;
    // A parked, sleeping or read-only chat gets the Hub's own answer: no wake, and never another chat's VM
    const parked =
      (tid !== null &&
        (this.parkedSandboxForThread(tid) !== undefined ||
          this.idleSleepingSandboxForThread(tid) !== undefined ||
          this.expiredThread(tid) !== undefined)) ||
      (cwd !== null && this.isAsleepWorkspace(cwd));
    if (!parked && tid && this.threadToSandbox.has(tid) && !this.pendingThreads.has(tid)) {
      try {
        sb = await this.resolveSandboxForThread(tid);
      } catch {
        sb = undefined;
      }
    }
    if (!parked && !sb && cwd) {
      sb = this.findSandboxByCwd(cwd);
    }
    if (!parked && !sb && hubProjId) {
      const key = this.projectKeyFromHubId(hubProjId);
      if (key) sb = this.anyRunningSandboxForProject(key);
    }

    if (sb) {
      try {
        const bridge = await this.ensureBridgeOpen(sb);
        bridge.forwardToClient(ws, reqId, tag, payload, headers);
        // Asked again when this chat's VM next sleeps, so its panels can be shown while it sleeps
        const chat = this.threadForWorkspaceRpc(tid, cwd);
        if (chat && this.threadToSandbox.get(chat) === sb.sandboxId) this.recordRead(chat, tag, payload);
        return;
      } catch {
        // fall through to cached fallback
      }
    }

    // A sleeping or read-only chat: what its panel showed when the VM went to sleep
    if (parked) {
      const chat = this.threadForWorkspaceRpc(tid, cwd);
      if (chat && this.serveCachedRead(ws, reqId, tag, payload, chat)) return;
    }

    // Zero running VMs for this project -> return clean cached fallback for composer calls
    const projKey =
      (hubProjId ? this.projectKeyFromHubId(hubProjId) : null) ??
      (cwd ? this.projectKeyFromWorkdir(cwd) : null);

    if (tag === "vcs.listRefs") {
      const template = projKey ? this.state.getHub()?.projectTemplates[projKey] : undefined;
      // A template stored by an older Hub may no longer have the shape the app decodes
      if (isVcsRefsResult(template?.vcsRefs)) {
        sendRpcExitSuccess(ws, reqId, template.vcsRefs);
        return;
      }
      const project = projKey ? this.state.getAllProjects(this.config)[projKey] : undefined;
      sendRpcExitSuccess(ws, reqId, fallbackVcsRefs(template?.defaultBranch ?? null, !!project?.repo));
      return;
    }

    if (tag === "projects.listEntries" || tag === "projects.searchEntries") {
      sendRpcExitSuccess(ws, reqId, { entries: [], truncated: false });
      return;
    }
    if (tag === "projects.listIgnoredFiles") {
      sendRpcExitSuccess(ws, reqId, { files: [], truncated: false });
      return;
    }
    if (tag === "subscribeVcsStatus" || tag === "subscribeVcsBranch") {
      // Keep VCS status/branch subscriptions open quietly when zero VMs are running for this project;
      // the payload lets the chat's VM take the stream over once it is up (`handOffLocalVcsStreams`)
      ws.data.localStreams.set(String(reqId), { rawId: reqId, tag, payload });
      return;
    }

    sendRpcExitFailure(ws, reqId, `No running sandbox for ${tag}`);
  }

  /** True while a chat has a VM: bound to a live record, or still spawning. */
  private threadHasVm(threadId: string): boolean {
    // A chat answered before its VM is up (booting, or resumed after a Hub restart) is not gone:
    // its requests wait for the VM through resolveSandboxForThread. A failed start has no VM.
    if (this.pendingThreads.get(threadId)?.record.phase === "booting") return true;
    if (this.inFlightSpawns.has(threadId)) return true;
    const sandboxId = this.threadToSandbox.get(threadId);
    if (!sandboxId || this.destroyingSandboxes.has(sandboxId)) return false;
    const sb = this.state.getHubSandbox(sandboxId);
    return !!sb && sb.phase !== "destroying";
  }

  /**
   * Forwards a chat-scoped RPC to that chat's VM. Chats are disposable: once a chat's VM is gone,
   * so are its files and pending requests, and the request fails here instead of reaching another
   * chat's VM (which must never see, say, a secret the user typed for this chat).
   */
  private async forwardToThreadVm(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    tag: string,
    payload: unknown,
    headers: unknown,
    threadId: string,
  ): Promise<void> {
    const parked = this.parkedSandboxForThread(threadId) !== undefined || this.expiredThread(threadId) !== undefined;
    // Answering a request the agent made (a secret, feedback) needs the VM; anything else waits for a message
    const asleep = !parked && !tag.endsWith(".answerRequest") && this.idleSleepingSandboxForThread(threadId) !== undefined;
    if (parked || asleep || !this.threadHasVm(threadId)) {
      if (tag === "preview.list") {
        // Asked for every open chat, drafts included: a chat with no VM has no previews
        sendRpcExitSuccess(ws, reqId, { sessions: [], serverEpoch: "boat-hub", revision: 0 });
        return;
      }
      if (tag === "orchestration.subscribePromptSuggestion") {
        // A chat with no VM has nothing to suggest; keep the stream open and quiet
        ws.data.localStreams.set(String(reqId), { rawId: reqId, tag });
        return;
      }
      // A parked chat's VM is stopped, not gone; the answer is the same shape, with its own text
      const expired = this.expiredThread(threadId);
      const detail = asleep
        ? SLEEPING_RPC_DETAIL
        : !parked
          ? THREAD_VM_GONE_DETAIL
          : expired
            ? expiredNoticeFor(expired, this.parkedTtlMs)
            : PARKED_RPC_DETAIL;
      const typed = threadGoneError(tag, payload, detail);
      if (typed) sendRpcExitFail(ws, reqId, typed);
      else sendRpcExitFailure(ws, reqId, detail);
      return;
    }
    try {
      const sb = await this.resolveSandboxForThread(threadId);
      this.lastActiveSandboxByClient.set(ws.data.clientId, sb.sandboxId);
      const bridge = await this.ensureBridgeOpen(sb);
      if (tag === "preview.list" && this.shouldProjectAgentTabs()) {
        const exit = await bridge.callUnary("preview.list", payload, 15_000);
        if (exit._tag === "Success") {
          sendRpcExitSuccess(ws, reqId, this.projectPreviewListResult(sb.sandboxId, exit.value));
        } else {
          sendRpcFrame(ws, { _tag: "Exit", requestId: reqId, exit });
        }
        return;
      }
      if (tag === "preview.close" && payload && typeof payload === "object") {
        const tabId = (payload as { tabId?: unknown }).tabId;
        if (typeof tabId === "string") this.projectedDesktopTabs.delete(tabId);
      }
      let forwardedPayload = payload;
      if (tag === "preview.open" && this.portGateway && payload && typeof payload === "object") {
        const url = (payload as { url?: unknown }).url;
        if (typeof url === "string") {
          const refreshed = this.portGateway.refreshPreviewUrl(url, sb.sandboxId);
          if (refreshed) {
            forwardedPayload = {
              ...(payload as Record<string, unknown>),
              url: refreshed,
            };
          }
        }
      }
      bridge.forwardToClient(ws, reqId, tag, forwardedPayload, headers);
    } catch (err) {
      // Waking or reaching the VM failed: transient, so untyped, and still never another VM
      sendRpcExitFailure(ws, reqId, err instanceof Error ? err.message : String(err));
    }
  }

  /**
   * `assets.createUrl` for a resource that names no chat. An `attachment` goes to the VM the Hub
   * uploaded it to, else each running VM is asked in turn; a `cwd` goes to the VM holding that
   * workspace. Returns false to leave the request to the generic fallback.
   */
  private async handleAssetUrlWithoutThread(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    payload: unknown,
    headers: unknown,
  ): Promise<boolean> {
    const resource = (payload as { resource?: unknown } | null)?.resource;
    if (!resource || typeof resource !== "object") return false;
    const res = resource as Record<string, unknown>;

    if (res._tag === "attachment" && typeof res.attachmentId === "string") {
      await this.createAttachmentAssetUrl(ws, reqId, payload, headers, res, res.attachmentId);
      return true;
    }
    if (typeof res.cwd === "string") {
      const sb = this.findSandboxByCwd(res.cwd);
      if (!sb) return false;
      try {
        const bridge = await this.ensureBridgeOpen(sb);
        bridge.forwardToClient(ws, reqId, "assets.createUrl", payload, headers);
      } catch (err) {
        sendRpcExitFailure(ws, reqId, err instanceof Error ? err.message : String(err));
      }
      return true;
    }
    return false;
  }

  private async createAttachmentAssetUrl(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    payload: unknown,
    headers: unknown,
    resource: Record<string, unknown>,
    attachmentId: string,
  ): Promise<void> {
    const notFound = { _tag: "AssetAttachmentNotFoundError", resource };
    const staged = this.stagedAttachments.get(attachmentId);
    if (staged) {
      // The client checks a finished upload before sending it; one still staged lives on the Hub
      if (!staged.bytes) {
        sendRpcExitFail(ws, reqId, notFound);
        return;
      }
      const token = randomToken(24);
      this.stagedAssetTokens.set(token, attachmentId);
      sendRpcExitSuccess(ws, reqId, {
        relativeUrl: `/api/assets/${token}/${encodeURIComponent(staged.name)}`,
        expiresAt: Date.now() + ATTACHMENT_UPLOAD_URL_TTL_MS,
      });
      return;
    }
    // An image in a sleeping chat's history: the copy the Hub kept when its VM went to sleep
    if (this.serveCachedAttachmentUrl(ws, reqId, attachmentId)) return;
    const ownerId = this.attachmentToSandbox.get(attachmentId);
    const owner = ownerId ? this.state.getHubSandbox(ownerId) : undefined;
    if (owner?.phase === "sleeping") {
      // A sleeping or parked VM is never woken to read; one already waking is waited for
      const waking = this.inFlightWakes.get(owner.sandboxId);
      if (!waking) {
        sendRpcExitFail(ws, reqId, notFound);
        return;
      }
      try {
        const bridge = await this.ensureBridgeOpen(await waking);
        bridge.forwardToClient(ws, reqId, "assets.createUrl", payload, headers);
      } catch (err) {
        sendRpcExitFailure(ws, reqId, err instanceof Error ? err.message : String(err));
      }
      return;
    }
    const running = this.state
      .listHubSandboxes()
      .filter((s) => s.phase === "running" && !this.destroyingSandboxes.has(s.sandboxId));
    const candidates = ownerId ? running.filter((s) => s.sandboxId === ownerId) : running;
    if (candidates.length === 0) {
      sendRpcExitFail(ws, reqId, notFound);
      return;
    }
    if (candidates.length === 1) {
      try {
        const bridge = await this.ensureBridgeOpen(candidates[0]);
        bridge.forwardToClient(ws, reqId, "assets.createUrl", payload, headers);
      } catch (err) {
        sendRpcExitFailure(ws, reqId, err instanceof Error ? err.message : String(err));
      }
      return;
    }
    // The Hub lost track of it (restart): ask each VM; only the one holding the file signs a URL
    for (const sb of candidates) {
      const bridge = this.bridges.get(sb.sandboxId);
      if (!bridge?.isOpen()) continue;
      const exit = await bridge.callUnary("assets.createUrl", payload, 15_000);
      if (exit._tag !== "Success") continue;
      for (const token of issuedUrlTokens("assets.createUrl", exit.value)) this.urlTokenToSandbox.set(token, sb.sandboxId);
      this.attachmentToSandbox.set(attachmentId, sb.sandboxId);
      sendRpcExitSuccess(ws, reqId, rewriteProjectIds(exit.value, sb.vmProjectId, sb.hubProjectId));
      return;
    }
    sendRpcExitFail(ws, reqId, notFound);
  }

  /** The client's `POST` of a staged upload's bytes; answered like T3's upload route. */
  private async receiveStagedUpload(req: Request, uploadToken: string, stagedId: string): Promise<Response> {
    const entry = this.stagedAttachments.get(stagedId);
    if (!entry || entry.expiresAt <= Date.now()) {
      this.stagedUploadTokens.delete(uploadToken);
      return new Response("Not Found", { status: 404 });
    }
    const contentLength = req.headers.get("content-length");
    if (contentLength !== null && Number(contentLength) !== entry.sizeBytes) {
      return new Response("Content-Length must match the upload size.", { status: 400 });
    }
    const bytes = new Uint8Array(await req.arrayBuffer());
    if (bytes.byteLength !== entry.sizeBytes) {
      return new Response(`Body was ${bytes.byteLength} bytes, expected ${entry.sizeBytes}.`, { status: 400 });
    }
    entry.bytes = bytes;
    this.stagedUploadTokens.delete(uploadToken);
    return new Response(null, { status: 204 });
  }

  /** Staged uploads a send payload (launch, `thread.create`, `message.dispatch`) refers to. */
  private stagedIdsIn(payload: Record<string, unknown>): string[] {
    const message = payload.initialMessage as { attachments?: unknown } | undefined;
    const lists = [message?.attachments, payload.attachments].filter(Array.isArray) as unknown[][];
    return lists
      .flat()
      .map((att) => (att && typeof att === "object" ? (att as { id?: unknown }).id : undefined))
      .filter((id): id is string => typeof id === "string" && this.stagedAttachments.has(id));
  }

  /** Keeps a waiting message's staged uploads until it reaches the VM: in memory, and on disk for a Hub restart. */
  private pinStagedAttachments(payload: Record<string, unknown>): void {
    for (const id of this.stagedIdsIn(payload)) {
      this.pinnedStagedAttachments.add(id);
      const staged = this.stagedAttachments.get(id);
      if (staged) this.stagedStore.save(staged);
    }
  }

  /**
   * Staged uploads a waiting message still has to send, read from the persisted messages (a held
   * message still queued, a booting chat's first message), whether or not the Hub holds them in memory.
   */
  private stagedIdsAwaitingDelivery(): Set<string> {
    const hub = this.state.getHub();
    const payloads: Record<string, unknown>[] = [];
    for (const record of Object.values(hub?.heldTurns ?? {})) {
      if (record.failedDelivery) continue;
      for (const turn of record.turns) if (turn.status === "queued") payloads.push(turn.payload);
    }
    for (const record of Object.values(hub?.pendingLaunches ?? {})) if (record.phase === "booting") payloads.push(record.payload);
    const ids = new Set<string>();
    for (const payload of payloads) {
      const message = payload.initialMessage as { attachments?: unknown } | undefined;
      for (const list of [message?.attachments, payload.attachments]) {
        if (!Array.isArray(list)) continue;
        for (const att of list) {
          const id = att && typeof att === "object" ? (att as { id?: unknown }).id : undefined;
          if (isHubStagedAttachmentId(id)) ids.add(id);
        }
      }
    }
    return ids;
  }

  /**
   * Removes the disk copies no waiting message refers to any more (it was sent, dropped or failed),
   * and those older than T3's sweep of pending uploads. Keeps the store as small as the waiting messages.
   */
  private pruneStagedCopies(): void {
    const stored = this.stagedStore.storedIds();
    if (stored.length === 0) return;
    const awaiting = this.stagedIdsAwaitingDelivery();
    const now = Date.now();
    for (const id of stored) {
      const createdAt = this.stagedStore.createdAt(id);
      if (awaiting.has(id) && createdAt !== null && now - createdAt <= STAGED_ATTACHMENT_MAX_AGE_MS) continue;
      this.stagedStore.remove(id);
    }
  }

  /** After a Hub restart: the uploads of the messages still waiting come back from disk, pinned. */
  private restoreStagedAttachments(): void {
    this.pruneStagedCopies();
    let restored = 0;
    for (const id of this.stagedIdsAwaitingDelivery()) {
      if (this.stagedAttachments.has(id)) continue;
      const staged = this.stagedStore.load(id);
      if (!staged) continue;
      this.stagedAttachments.set(id, staged);
      this.pinnedStagedAttachments.add(id);
      restored++;
    }
    if (restored > 0) console.log(`[hub] restored ${restored} staged attachment(s) of queued messages from disk`);
  }

  private dropStagedAttachment(attachmentId: string): void {
    this.pinnedStagedAttachments.delete(attachmentId);
    this.stagedAttachments.delete(attachmentId);
    for (const map of [this.stagedUploadTokens, this.stagedAssetTokens]) {
      for (const [token, id] of map) if (id === attachmentId) map.delete(token);
    }
  }

  /** Forgets staged uploads never sent, after a day as T3 does (and unfinished ones once their URL expired). */
  private sweepStagedAttachments(): void {
    const now = Date.now();
    for (const staged of this.stagedAttachments.values()) {
      if (this.pinnedStagedAttachments.has(staged.id)) continue;
      const stale = staged.bytes ? now - staged.createdAt > STAGED_ATTACHMENT_MAX_AGE_MS : staged.expiresAt <= now;
      if (stale) this.dropStagedAttachment(staged.id);
    }
  }

  /**
   * `failLost`: a staged id the Hub no longer holds fails the replay (`StagedAttachmentLostError`)
   * instead of passing an id the VM does not know: for messages the Hub kept across a restart (held
   * messages, a booting chat's first message). A direct send passes it on, as before.
   */
  private async replayStagedAttachmentsInPayload(
    sb: HubSandboxRecord,
    bridge: HubVmBridge,
    payload: Record<string, unknown>,
    opts: { failLost?: boolean } = {},
  ): Promise<Record<string, unknown>> {
    const msg =
      (payload.initialMessage as Record<string, unknown> | undefined) ??
      (Array.isArray(payload.attachments) ? payload : undefined);
    if (!msg || !Array.isArray(msg.attachments) || msg.attachments.length === 0) return payload;

    const remapped = new Map<string, string>();
    const nextAttachments: unknown[] = [];

    for (const rawAtt of msg.attachments) {
      if (!rawAtt || typeof rawAtt !== "object") {
        nextAttachments.push(rawAtt);
        continue;
      }
      const att = rawAtt as Record<string, unknown>;
      const id = typeof att.id === "string" ? att.id : "";
      const staged = this.stagedAttachments.get(id);
      if (!staged || !staged.bytes) {
        // An id only the Hub knows would reach the VM as an unknown attachment: fail it here, clearly
        if (opts.failLost && isHubStagedAttachmentId(id)) throw new StagedAttachmentLostError(typeof att.name === "string" ? att.name : id);
        nextAttachments.push(att);
        continue;
      }
      // Same request the client made (type included, so a file is stored as a file), then the bytes
      const created = await bridge.callUnary("attachments.createUploadUrl", replayUploadRequest(staged));
      const res = (created._tag === "Success" ? created.value : null) as { attachmentId?: string; relativeUrl?: string } | null;
      if (!res?.attachmentId || !res.relativeUrl) {
        const reason = created._tag === "Success" ? "no upload URL" : formatRpcFailure(created.cause);
        throw new Error(`Attachment '${staged.name}' could not be sent to the chat's VM: ${reason}`);
      }
      const upload = await fetch(`${sb.upstreamUrl}${res.relativeUrl}`, {
        method: "POST",
        headers: {
          ...(sb.upstreamHeaders ?? {}),
          "content-type": staged.mimeType,
          "content-length": String(staged.bytes.byteLength),
        },
        body: Buffer.from(staged.bytes),
      });
      await upload.body?.cancel();
      if (!upload.ok) {
        throw new Error(`Attachment '${staged.name}' could not be sent to the chat's VM: upload rejected (${upload.status})`);
      }
      remapped.set(id, res.attachmentId);
      this.attachmentToSandbox.set(res.attachmentId, sb.sandboxId);
      this.dropStagedAttachment(id);
      nextAttachments.push({ ...att, id: res.attachmentId });
    }

    if (remapped.size === 0) return payload;
    let serialized = JSON.stringify({ ...payload, ...(payload.initialMessage ? { initialMessage: { ...msg, attachments: nextAttachments } } : { attachments: nextAttachments }) });
    for (const [oldId, newId] of remapped) {
      serialized = serialized.replaceAll(oldId, newId);
    }
    return JSON.parse(serialized) as Record<string, unknown>;
  }

  /** Spawn a brand-new Boat VM dedicated to a single chat thread. */
  async spawnSandboxForThread(
    projectKey: string,
    threadId: string,
    onProgress?: (update: { sandboxId?: string | null; phase?: HubSandboxPhase; step: string }) => void,
  ): Promise<HubSandboxRecord> {
    const existingPromise = this.inFlightSpawns.get(threadId);
    if (existingPromise) return existingPromise;

    const existingSbId = this.threadToSandbox.get(threadId);
    if (existingSbId) {
      const sb = this.state.getHubSandbox(existingSbId);
      if (sb && sb.phase === "running") return sb;
    }

    const promise = this.doSpawnSandboxForThread(projectKey, threadId, onProgress).finally(() => {
      this.inFlightSpawns.delete(threadId);
    });
    this.inFlightSpawns.set(threadId, promise);
    return promise;
  }

  private async doSpawnSandboxForThread(
    projectKey: string,
    threadId: string,
    onProgress?: (update: { sandboxId?: string | null; phase?: HubSandboxPhase; step: string }) => void,
  ): Promise<HubSandboxRecord> {
    const allProjects = this.state.getAllProjects(this.config);
    const project = allProjects[projectKey];
    if (!project) throw new Error(`Unknown project "${projectKey}"`);
    const limitErr = await this.ensureHubCapacityForLaunch();
    if (limitErr) {
      throw new Error(limitErr);
    }

    // Per-phase boot times, logged when the VM is ready or fails
    const phaseMs: Record<string, number> = {};
    const spawnStartedAt = Date.now();
    let phaseStartedAt = spawnStartedAt;
    const lap = (phase: string) => {
      const now = Date.now();
      phaseMs[phase] = now - phaseStartedAt;
      phaseStartedAt = now;
    };
    /** Phases that overlap the sequential ones above (Klav runs during upload and sync). */
    const parallelMs: Record<string, number> = {};
    const timings = () =>
      `${[
        ...Object.entries(phaseMs).map(([k, v]) => `${k}=${v}ms`),
        ...Object.entries(parallelMs).map(([k, v]) => `${k}=${v}ms(parallel)`),
      ].join(" ")} total=${Date.now() - spawnStartedAt}ms`;

    const supportsSnapshots = hasCapability(this.boat, "snapshots") && typeof this.boat.listSnapshots === "function";
    let snapshotToUse: string | undefined = supportsSnapshots ? project.snapshot : undefined;
    let effectiveProject: ProjectConfig = project;
    let fallbackCloning = false;
    if (supportsSnapshots) {
      let snapshots = await this.boat.listSnapshots!();
      if (
        !snapshots.includes(project.snapshot) &&
        "invalidateSnapshotCache" in this.boat &&
        typeof (this.boat as { invalidateSnapshotCache?: () => void }).invalidateSnapshotCache === "function"
      ) {
        (this.boat as { invalidateSnapshotCache: () => void }).invalidateSnapshotCache();
        snapshots = await this.boat.listSnapshots!();
      }
      if (!snapshots.includes(project.snapshot)) {
        if (snapshots.includes(this.config.boat.baseSnapshot) && project.bakeCmd) {
          snapshotToUse = this.config.boat.baseSnapshot;
          fallbackCloning = true;
          effectiveProject = {
            ...project,
            bootCmd: project.bootCmd ? `${project.bakeCmd}\n${project.bootCmd}` : project.bakeCmd,
          };
        } else {
          throw new Error(`Golden snapshot "${project.snapshot}" does not exist yet. Run \`sentinel bake ${projectKey}\` first.`);
        }
      }
    } else if (project.bakeCmd) {
      fallbackCloning = true;
      effectiveProject = {
        ...project,
        bootCmd: project.bootCmd ? `${project.bakeCmd}\n${project.bootCmd}` : project.bakeCmd,
      };
    }

    const hub = this.state.ensureHub(this.config.hub?.label ?? "Boat", Object.keys(allProjects));
    const hubProjectId = hub.projectIds[projectKey] ?? randomUUID();
    const size = project.size ?? this.config.boat.defaultSize;
    const shortThread = threadId.replace(/[^a-z0-9]/gi, "").slice(0, 6).toLowerCase() || "chat";
    const sandboxName = `${this.config.boat.sandboxPrefix}hub-${shortThread}-${Date.now().toString(36)}`;
    const watchdogSecret = randomToken(32);
    const llmToken = this.config.llmProxy ? `t3llm_${randomToken(24)}` : null;
    const mcpToken = this.config.mcpProxy ? `t3mcp_${randomToken(24)}` : null;

    let sandboxId: string | null = null;
    let klavAgentName: string | null = null;
    let klavTask: Promise<unknown> | null = null;
    const setupStartedAt = new Date().toISOString();
    let setupSeq = 0;
    const emitStage = (
      activeStage: "fetch" | "checkout" | "setup-script" | "agent" | "done" | "failed",
      detail: string,
      percent: number,
      errorMsg: string | null = null,
    ) => {
      const now = new Date().toISOString();
      const order: Array<"fetch" | "checkout" | "submodules" | "setup-script" | "agent"> = [
        "fetch",
        "checkout",
        "submodules",
        "setup-script",
        "agent",
      ];
      const activeIdx =
        activeStage === "done"
          ? order.length
          : activeStage === "failed"
            ? Math.max(0, order.indexOf("setup-script"))
            : order.indexOf(activeStage);
      const stages: WorktreeSetupStageState[] = order.map((id, idx) => {
        if (id === "submodules") {
          return {
            id,
            status: activeIdx > idx ? "skipped" : "pending",
            startedAt: null,
            endedAt: activeIdx > idx ? now : null,
            percent: null,
            detail: null,
            tail: [],
          };
        }
        if (activeStage === "done" || idx < activeIdx) {
          return {
            id,
            status: "done",
            startedAt: setupStartedAt,
            endedAt: now,
            percent: 100,
            detail: idx === activeIdx - 1 ? detail.slice(0, 200) : null,
            tail: [],
          };
        }
        if (activeStage === "failed" && idx === activeIdx) {
          return {
            id,
            status: "failed",
            startedAt: setupStartedAt,
            endedAt: now,
            percent,
            detail: detail.slice(0, 200),
            tail: errorMsg ? [errorMsg.slice(0, 400)] : [],
          };
        }
        if (idx === activeIdx) {
          return {
            id,
            status: "running",
            startedAt: now,
            endedAt: null,
            percent,
            detail: detail.slice(0, 200),
            tail: [detail.slice(0, 400)],
          };
        }
        return {
          id,
          status: "pending",
          startedAt: null,
          endedAt: null,
          percent: null,
          detail: null,
          tail: [],
        };
      });
      this.publishWorktreeSetup(threadId, {
        threadId,
        phase: activeStage === "done" ? "done" : activeStage === "failed" ? "failed" : "running",
        startedAt: setupStartedAt,
        endedAt: activeStage === "done" || activeStage === "failed" ? now : null,
        branch: null,
        baseRef: snapshotToUse ?? null,
        worktreePath: effectiveProject.workdir,
        setupScript: null,
        stages,
        error: errorMsg ? errorMsg.slice(0, 1000) : null,
        sequence: ++setupSeq,
      });
    };

    try {
      const notifyProgress = (phase: HubSandboxPhase, step: string) => {
        onProgress?.({ sandboxId, phase, step });
      };
      emitStage("fetch", `Creating ${this.boat.name} VM (${size}) from ${snapshotToUse ?? "base image"}...`, 15);
      notifyProgress("booting", `Creating ${this.boat.name} VM (${size}) from ${snapshotToUse ?? "base image"}...`);
      console.log(
        `[hub] spawning fresh VM ${sandboxName} via ${this.boat.name} for project="${projectKey}" thread=${threadId} (snapshot=${snapshotToUse ?? "base-image"})`,
      );
      lap("prepare");
      // The reaper deletes prefixed VMs it doesn't know; hold it off until create() returns the ID
      const pendingCreate = `pending-create:${sandboxName}`;
      this.lifecycle.trackInFlightSandbox(pendingCreate);
      try {
        sandboxId = await this.boat.create({ name: sandboxName, size, fromSnapshot: snapshotToUse });
      } finally {
        this.lifecycle.untrackInFlightSandbox(pendingCreate);
      }
      this.lifecycle.trackInFlightSandbox(sandboxId);
      lap("create");
      await this.lifecycle.materializeSyncCacheInSandbox(sandboxId);

      if (effectiveProject.klav && this.klav) {
        emitStage("checkout", `VM ${sandboxId} created — attaching zero-trust Klav proxy...`, 40);
        notifyProgress("booting", `VM ${sandboxId} created — attaching zero-trust Klav proxy...`);
        // Runs alongside the file upload and repo sync; provisioning waits for it before T3 starts
        const klavStartedAt = Date.now();
        klavTask = this.klav.provisionForSandbox(this.boat, sandboxId, effectiveProject.klav).then((prov) => {
          klavAgentName = prov.agentName;
          parallelMs.klav = Date.now() - klavStartedAt;
          return prov;
        });
        // Its rejection surfaces through provisioning (or the failure path below), never unhandled
        klavTask.catch(() => {});
      } else {
        emitStage("checkout", `VM ${sandboxId} created — preparing workspace...`, 40);
        notifyProgress("booting", `VM ${sandboxId} created — preparing workspace...`);
      }

      emitStage(
        "setup-script",
        fallbackCloning
          ? `Cloning ${projectKey} & starting T3 Code inside ${sandboxId}...`
          : `Starting T3 Code server & watchdog inside ${sandboxId}...`,
        68,
      );
      notifyProgress(
        fallbackCloning ? "cloning" : "starting_t3",
        fallbackCloning
          ? `Cloning ${projectKey} & starting T3 Code inside ${sandboxId}...`
          : `Starting T3 Code server & watchdog inside ${sandboxId}...`,
      );
      const provisioned = await this.lifecycle.provisionStandaloneVm({
        sandboxId,
        watchdogSlotKey: `hub:${sandboxId}`,
        environmentId: hub.environmentId,
        label: hub.label,
        projectName: projectKey,
        project: effectiveProject,
        watchdogSecret,
        llmToken,
        mcpToken,
        mintToken: true,
        injectProviderSessions: true,
        installProviderRuntimes: !supportsSnapshots,
        // A fallback clone is already fresh; a project snapshot is as old as its bake
        syncRepoToRemote: !fallbackCloning && project.syncToRemoteOnStart !== false,
        autoUpsize: this.autoUpsizeConfigForSize(projectKey, size),
        ...(klavTask ? { beforeBoot: klavTask } : {}),
      });

      lap("provision");
      // Upload, sync and the Klav wait run inside provisioning: report each as its own phase, in boot order,
      // and keep `provision` for the rest (.env, bootCmd, provision-base.sh). `klav` overlaps upload and
      // sync, so it is logged apart as a parallel phase
      let provisionRestMs = phaseMs.provision ?? 0;
      delete phaseMs.provision;
      const inner: Array<[string, number | undefined]> = [
        ["upload", provisioned.uploadMs],
        ["sync", provisioned.repoSyncMs],
        ["klav-wait", provisioned.klavWaitMs || undefined],
      ];
      for (const [phase, ms] of inner) {
        if (ms === undefined) continue;
        phaseMs[phase] = ms;
        provisionRestMs -= ms;
      }
      phaseMs.provision = provisionRestMs;
      if (!provisioned.upstreamToken) {
        throw new Error(`T3 server inside ${sandboxId} returned no upstreamToken`);
      }

      emitStage("agent", `Connecting live stream to VM ${sandboxId}...`, 90);
      const endpoint = await this.boat.exposePort(sandboxId, 3773, {
        visibility: this.config.boat.hostVisibility,
      });
      const vmProjectId = await ensureT3Project(
        endpoint.url,
        provisioned.upstreamToken,
        projectKey,
        effectiveProject.workdir,
        endpoint.headers,
      );
      lap("expose");
      const now = new Date().toISOString();

      const record: HubSandboxRecord = {
        sandboxId,
        project: projectKey,
        hubProjectId,
        vmProjectId,
        snapshot: snapshotToUse ?? "base-image",
        size,
        upstreamUrl: endpoint.url,
        upstreamHeaders: endpoint.headers ?? null,
        upstreamToken: provisioned.upstreamToken,
        watchdogSecret,
        llmToken,
        mcpToken,
        klavAgentName,
        ...(provisioned.syncManifest ? { syncManifest: provisioned.syncManifest } : {}),
        threadIds: [threadId],
        worktreePaths: [],
        phase: "running",
        createdAt: now,
        lastActiveAt: now,
        lastHeartbeatAt: now,
        sleepingSince: null,
        sleepReason: null,
      };

      const injected = provisioned.injectedProviderSessions ?? [];
      // The VM already holds the stored copy: its first `authenticated` report needs no re-read
      this.lifecycle.providerSessions.markInjected(sandboxId, injected);
      this.state.setHubSandbox(record);
      this.threadToSandbox.set(threadId, sandboxId);
      this.attachBridge(record);
      await this.bridges.get(sandboxId)!.waitUntilOpen(20_000);
      lap("bridge");
      await this.settingsReplayDone(sandboxId);
      lap("settings");
      // T3 may still report the status it probed before the sign-in was placed; re-check in the background
      for (const instanceId of injected) this.refreshInjectedProvider(sandboxId, instanceId);

      const sync = provisioned.repoSync;
      emitStage(
        "done",
        sync?.status === "synced"
          ? `Boat VM ${sandboxId} (${size}) ready on origin/${sync.branch} (${sync.to.slice(0, 7)})`
          : sync?.status === "failed"
            ? `Boat VM ${sandboxId} (${size}) ready, but the repo could not be updated from origin (${sync.reason}): this chat starts on the snapshot's code`
            : `Boat VM ${sandboxId} (${size}) ready`,
        100,
      );
      console.log(`[hub] sandbox ${sandboxId} ready for thread=${threadId} (project=${projectKey}): ${timings()}`);
      return record;
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      console.warn(`[hub] VM boot for thread=${threadId} failed after ${timings()}`);
      emitStage("failed", `Boat VM boot failed`, 100, msg);
      // Klav may still be running (the upload failed first): let it settle so the agent it made is revoked
      if (klavTask) await klavTask.catch(() => {});
      if (sandboxId) {
        // The bridge may already be attached and the chat routed here: neither outlives the record
        this.bridges.get(sandboxId)?.stop();
        this.bridges.delete(sandboxId);
        if (this.threadToSandbox.get(threadId) === sandboxId) this.threadToSandbox.delete(threadId);
        this.state.removeHubSandbox(sandboxId);
        this.state.queueDelete(sandboxId, "hub-failed-spawn", klavAgentName);
        void this.lifecycle.reaperTick();
      } else if (klavAgentName && this.klav) {
        await this.klav.revokeForSandbox(klavAgentName).catch(() => {});
      }
      throw err;
    } finally {
      if (sandboxId) {
        this.lifecycle.untrackInFlightSandbox(sandboxId);
      }
    }
  }

  private async resolveSandboxForThread(threadId: string): Promise<HubSandboxRecord> {
    // A chat answered before its VM was ready: wait until the thread exists there (or fail with its error)
    const pending = this.pendingThreads.get(threadId);
    if (pending) await pending.ready;

    const inFlight = this.inFlightSpawns.get(threadId);
    if (inFlight) return inFlight;

    const sandboxId = this.threadToSandbox.get(threadId);
    if (!sandboxId) {
      throw new Error(`No Boat sandbox found for thread "${threadId}"`);
    }
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb) {
      this.threadToSandbox.delete(threadId);
      throw new Error(`Sandbox "${sandboxId}" no longer exists`);
    }
    // Mid-sleep the record still says running, but its bridge and Klav sandbox are gone: wake it again
    if (sb.phase === "sleeping" || this.inFlightSleeps.has(sandboxId)) {
      return this.wakeHubSandbox(sandboxId);
    }
    if (sb.phase !== "running") {
      throw new Error(`Sandbox "${sandboxId}" is ${sb.phase}`);
    }
    return sb;
  }

  /** Listens to wake transitions (start, success, failure) of sleeping chat VMs; returns an unsubscribe. */
  onWakeTransition(listener: HubWakeListener): () => void {
    this.wakeListeners.add(listener);
    return () => this.wakeListeners.delete(listener);
  }

  private emitWake(event: HubWakeEvent): void {
    for (const listener of this.wakeListeners) {
      try {
        listener(event);
      } catch (err) {
        console.warn(`[hub] wake listener failed: ${redactForLog(err)}`);
      }
    }
  }

  /** Resolved watchdog auto-upsize thresholds for a VM, unless disabled or already at the target size. */
  private autoUpsizeConfigForSize(projectName: string, currentSize: string) {
    const project = this.state.getAllProjects(this.config)[projectName];
    const resolved = resolveAutoUpsizeConfig(this.config, project);
    return resolved && resolved.to !== currentSize ? resolved : null;
  }

  /** Klav settings of a project whose VMs get a fresh proxy sandbox on every wake; `null` otherwise. */
  private klavProxyProject(projectName: string): ProjectKlavConfig | null {
    if (this.config.klav?.mode !== "proxy" || !this.klav) return null;
    return this.state.getAllProjects(this.config)[projectName]?.klav ?? null;
  }

  /** A wake, sleep, upsize or destroy of this sandbox is in flight. */
  private hubSandboxBusy(sandboxId: string): boolean {
    return (
      this.inFlightWakes.has(sandboxId) ||
      this.startingWakes.has(sandboxId) ||
      this.inFlightSleeps.has(sandboxId) ||
      this.inFlightUpsizes.has(sandboxId) ||
      this.destroyingSandboxes.has(sandboxId)
    );
  }

  /**
   * Single-flight per sandbox: the wake is registered before its first await, so simultaneous callers
   * join one wake. A running record mid-sleep is about to stop: the wake waits for the sleep, then resumes.
   */
  async wakeHubSandbox(sandboxId: string): Promise<HubSandboxRecord> {
    const existing = this.inFlightWakes.get(sandboxId) ?? this.startingWakes.get(sandboxId);
    if (existing) return existing;
    if (this.destroyingSandboxes.has(sandboxId)) throw new Error(`Hub sandbox "${sandboxId}" is being destroyed`);

    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb) throw new Error(`Unknown hub sandbox "${sandboxId}"`);
    if (sb.phase === "running" && !this.inFlightSleeps.has(sandboxId)) return sb;

    const starting = this.startWake(sandboxId).finally(() => {
      if (this.startingWakes.get(sandboxId) === starting) this.startingWakes.delete(sandboxId);
    });
    this.startingWakes.set(sandboxId, starting);
    return starting;
  }

  private async startWake(sandboxId: string): Promise<HubSandboxRecord> {
    await this.inFlightSleeps.get(sandboxId)?.catch(() => {});
    let sb = this.state.getHubSandbox(sandboxId);
    if (sb?.parkedAt && this.autoArchiveOnLimit) {
      await this.ensureHubCapacityForLaunch(sandboxId);
      sb = this.state.getHubSandbox(sandboxId);
    }
    if (!sb) throw new Error(`Unknown hub sandbox "${sandboxId}"`);
    if (this.destroyingSandboxes.has(sandboxId)) throw new Error(`Hub sandbox "${sandboxId}" is being destroyed`);
    if (sb.phase === "running" && !this.inFlightSleeps.has(sandboxId)) return sb;
    const refusal = this.wakeRefusal(sb);
    if (refusal) throw refusal;

    const promise = this.doWakeHubSandbox(sandboxId).finally(() => {
      if (this.inFlightWakes.get(sandboxId) === promise) this.inFlightWakes.delete(sandboxId);
    });
    this.inFlightWakes.set(sandboxId, promise);
    return promise;
  }

  /** Why a wake of this sleeping VM would be refused before it starts (no resume, no backoff); null if it can start. */
  private wakeRefusal(sb: HubSandboxRecord): Error | null {
    // During the cooldown after a failed wake: no resume, no Klav sandbox, no log line
    const failure = sb.wakeFailure;
    if (failure && Date.parse(failure.retryAfter) > Date.now()) {
      return new HubWakeCooldownError(sb.sandboxId, failure.step, failure.reason, failure.retryAfter);
    }
    // A parked VM takes a place under the limit again; with none free, no wake starts (and no backoff)
    if (sb.parkedAt) {
      const max = this.config.hub?.maxSandboxes ?? 10;
      const active = this.activeSandboxCount();
      if (active >= max) {
        return new HubParkedCapacityError(
          `Hub sandbox limit reached (${active}/${max}): this settled chat's VM can wake once another chat is settled or archived.`,
        );
      }
    }
    return null;
  }

  /**
   * Waits until the provider no longer reports the VM `stopping` (CLI) or `archiving` (REST API). Boat's `stop`
   * returns while the VM is still being snapshotted (7–15 s via the CLI, minutes via the API for a big disk), and a
   * `resume` in that window fails with `sandbox_stopping`.
   * Returns at once when the VM is past that or `info` fails; throws once `stopSettleTimeoutMs` passes.
   */
  private async waitForSandboxStopped(sandboxId: string): Promise<void> {
    const deadline = Date.now() + this.stopSettleTimeoutMs;
    for (;;) {
      const info = await this.boat.info(sandboxId).catch(() => null);
      if (info?.state !== "stopping" && info?.state !== "archiving") return;
      if (Date.now() >= deadline) {
        throw new Error(`Sandbox ${sandboxId} is still stopping after ${Math.round(this.stopSettleTimeoutMs / 1000)}s`);
      }
      await Bun.sleep(this.stopSettlePollMs);
    }
  }

  /** `resume`, retried once after the VM finishes stopping when Boat refused it with `sandbox_stopping`. */
  private async resumeAfterStop(sandboxId: string, size: string): Promise<ResumeResult> {
    const resume = this.boat.resume!.bind(this.boat);
    try {
      return await resume(sandboxId, size);
    } catch (err) {
      if (!isSandboxStoppingError(err)) throw err;
      console.log(`[hub] sandbox ${sandboxId} is still stopping; resuming once it has stopped`);
      await this.waitForSandboxStopped(sandboxId);
      return resume(sandboxId, size);
    }
  }

  private async doWakeHubSandbox(sandboxId: string): Promise<HubSandboxRecord> {
    // A sleep still releasing Klav or pausing must finish before the resume
    await this.inFlightSleeps.get(sandboxId)?.catch(() => {});
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb) throw new Error(`Unknown hub sandbox "${sandboxId}"`);
    if (this.destroyingSandboxes.has(sandboxId)) throw new Error(`Hub sandbox "${sandboxId}" is being destroyed`);
    if (sb.phase === "running") return sb;

    if (!hasCapability(this.boat, "pause") || !this.boat.resume) {
      throw new Error(`Provider "${this.boat.name}" does not support pause/resume`);
    }

    this.clearPauseRetry(sandboxId);
    this.clearAsleepDelete(sandboxId);
    this.emitWake({ type: "wake-start", sandboxId, threadIds: [...sb.threadIds] });
    console.log(`[hub] waking sleeping sandbox ${sandboxId} (${sb.project})`);
    let step = "resume";
    let resumed = false;
    let newKlavSandbox: string | null = null;
    try {
      const res = await this.resumeAfterStop(sandboxId, sb.size);
      if (res === "data_expired" && sb.parkedAt) {
        // Boat dropped the parked VM early: the chat stays, read only
        const threadIds = [...sb.threadIds];
        const notice = expiredNoticeFor({ reason: "data-expired" }, this.parkedTtlMs);
        await this.expireParkedSandbox(sandboxId, "data-expired", { duringWake: true });
        console.warn(`[hub] wake of parked sandbox ${sandboxId} failed at step resume: its disk expired; its chat is read only`);
        this.emitWake({ type: "wake-failure", sandboxId, threadIds, step, reason: notice, retryAfter: null, attempts: 1 });
        throw new HubWakeFailedError(notice);
      }
      if (res === "data_expired") {
        const threadIds = [...sb.threadIds];
        await this.destroyHubSandbox(sandboxId, "data-expired", { duringWake: true });
        const reason = "Sandbox disk expired after 14 days stopped";
        console.warn(`[hub] wake of sandbox ${sandboxId} failed at step resume: ${reason}; sandbox destroyed`);
        this.emitWake({ type: "wake-failure", sandboxId, threadIds, step, reason, retryAfter: null, attempts: 1 });
        throw new HubWakeFailedError(reason);
      }
      resumed = true;

      await this.lifecycle.materializeSyncCacheInSandbox(sandboxId);
      await this.lifecycle.syncAgentFilesToSandbox(sandboxId, sb.syncManifest).catch((err) => {
        console.warn(
          `[sync-dirs] wake sync failed for ${sandboxId}; continuing wake with the sandbox's existing files: ${redactForLog(err)}`,
        );
      });
      let nextSyncManifest = this.state.getHubSandbox(sandboxId)?.syncManifest ?? sb.syncManifest;

      const project = this.state.getAllProjects(this.config)[sb.project];
      const klavProject = this.klavProxyProject(sb.project);
      let nextKlavAgent = sb.klavAgentName;
      if (klavProject && this.klav) {
        // Overlap revoking any stale local Klav proxy sandbox with releasing the remote VM forwarder
        step = "klav-forward-cleanup";
        const previous = sb.klavAgentName;
        const revokeTask = previous
          ? this.klav
              .revokeForSandbox(previous)
              .catch((err) => {
                console.warn(`[hub] Klav revoke of previous sandbox failed for ${sandboxId}: ${redactForLog(err)}`);
              })
              .then(() => {
                this.state.updateHubSandbox(sandboxId, (s) => {
                  if (s.klavAgentName === previous) s.klavAgentName = null;
                });
              })
          : Promise.resolve();
        await Promise.all([
          revokeTask,
          releaseVmForwarder(this.boat, sandboxId, { termTimeoutSecs: this.forwarderTermTimeoutSecs }),
        ]);
        step = "klav-provision";
        const prov = await this.klav.provisionForSandbox(this.boat, sandboxId, klavProject);
        newKlavSandbox = prov.agentName;
        nextKlavAgent = prov.agentName;
      }

      const llmToken = this.config.llmProxy ? `t3llm_${randomToken(24)}` : null;
      const mcpToken = this.config.mcpProxy ? `t3mcp_${randomToken(24)}` : null;
      const resolvedAutoUpsize = resolveAutoUpsizeConfig(this.config, project);
      const wakeT3Version = this.config.t3.autoUpdateOnWake ? await this.wakeT3Version() : undefined;
      const needsVmProvision = !!(llmToken || mcpToken || resolvedAutoUpsize || wakeT3Version);
      if (needsVmProvision) {
        step = "provision-vm";
        // syncDirs were refreshed before Klav/runtime settings; this pass only re-injects ephemeral boot state
        // and, with `t3.autoUpdateOnWake`, moves T3 to the version fresh chats get.
        await this.lifecycle.provisionStandaloneVm({
          sandboxId,
          watchdogSlotKey: `hub:${sandboxId}`,
          environmentId: this.state.ensureHub().environmentId,
          label: this.state.ensureHub().label,
          projectName: sb.project,
          project,
          watchdogSecret: sb.watchdogSecret,
          llmToken,
          mcpToken,
          mintToken: false,
          autoUpsize: !sb.upsizedAt && resolvedAutoUpsize && resolvedAutoUpsize.to !== sb.size ? resolvedAutoUpsize : null,
          skipSyncDirs: true,
          t3Version: wakeT3Version,
        });
      }

      step = "expose-port";
      const endpoint = await this.boat.exposePort(sandboxId, 3773, {
        visibility: this.config.boat.hostVisibility,
      });
      const now = new Date().toISOString();
      const updated = this.state.updateHubSandbox(sandboxId, (s) => {
        s.upstreamUrl = endpoint.url;
        s.upstreamHeaders = endpoint.headers ?? null;
        s.llmToken = llmToken;
        s.mcpToken = mcpToken;
        s.klavAgentName = nextKlavAgent;
        if (nextSyncManifest) s.syncManifest = nextSyncManifest;
        s.phase = "running";
        s.lastActiveAt = now;
        s.lastHeartbeatAt = now;
        s.sleepingSince = null;
        s.wakeFailure = null;
      })!;
      // A woken VM has fresh processes: no CPU window or class from before it slept
      this.vmHealth.forget(sandboxId);

      step = "bridge";
      this.attachBridge(updated);
      await this.bridges.get(sandboxId)!.waitUntilOpen(this.wakeBridgeTimeoutMs);
      step = "settings-replay";
      await this.settingsReplayDone(sandboxId);
      // Before anything else reaches the VM (held visits, held messages): what was recorded while it slept
      step = "queued-commands";
      await this.deliverQueuedCommands(sandboxId);
      if (this.state.getHubSandbox(sandboxId)?.parkedAt) {
        // Only a whole wake unparks: a failed one rolls the VM back to parked
        this.state.updateHubSandbox(sandboxId, (s) => {
          s.parkedAt = null;
        });
        this.unparkedAt.set(sandboxId, Date.now());
        console.log(`[hub] unparked sandbox ${sandboxId}; it counts toward the limit again`);
      }
      // Only a wake that reached a healthy bridge clears the pause reason; a bridge/settings failure
      // rolls the record back to sleeping with the reason that paused it still intact.
      this.state.updateHubSandbox(sandboxId, (s) => {
        s.sleepReason = null;
      });
      this.emitWake({ type: "wake-success", sandboxId, threadIds: [...updated.threadIds] });
      return this.state.getHubSandbox(sandboxId) ?? updated;
    } catch (err) {
      if (err instanceof HubWakeFailedError) throw err;
      const failure = await this.rollBackFailedWake(sandboxId, { step, resumed, newKlavSandbox, err });
      // Its chats may all be closed by commands recorded while it slept: the grace timer the wake cleared runs again
      if (this.state.getHubSandbox(sandboxId)?.queuedCommands?.length) {
        void this.closeSleepingSandboxIfDone(sandboxId, "failed wake with commands queued while asleep").catch(() => {});
      }
      throw new HubWakeFailedError(
        `Waking chat VM ${sandboxId} failed at ${failure.step} (${failure.reason}); next try after ${failure.retryAfter}`,
      );
    }
  }

  /**
   * Undoes a wake that failed after it started: no bridge, no Klav sandbox, no LLM token, the VM paused
   * again (or a pause retry scheduled), and a failure record that holds off the next wake.
   */
  private async rollBackFailedWake(
    sandboxId: string,
    ctx: { step: string; resumed: boolean; newKlavSandbox: string | null; err: unknown },
  ): Promise<HubWakeFailure> {
    const reason = redactForLog(ctx.err);
    this.bridges.get(sandboxId)?.stop();
    this.bridges.delete(sandboxId);
    this.media.closeSandbox(sandboxId, MEDIA_RETRY_CLOSE, "The chat's VM could not wake");
    this.invalidateSandboxNetworking(sandboxId);

    if (ctx.newKlavSandbox && this.klav) {
      await releaseVmForwarder(this.boat, sandboxId, { termTimeoutSecs: this.forwarderTermTimeoutSecs }).catch(() => {});
      await this.klav.revokeForSandbox(ctx.newKlavSandbox).catch((err) => {
        console.warn(`[hub] Klav revoke after failed wake failed for ${sandboxId}: ${redactForLog(err)}`);
      });
    }

    // A resume that threw may still have started the VM (or a previous failure left it running)
    const previous = this.state.getHubSandbox(sandboxId)?.wakeFailure;
    let needsPause = ctx.resumed || previous?.vmPaused === false;
    if (!needsPause) {
      const info = await this.boat.info(sandboxId).catch(() => null);
      needsPause = isLiveSandboxState(info?.state);
    }
    let vmPaused = !needsPause;
    if (needsPause && this.boat.pause) {
      try {
        await this.boat.pause(sandboxId);
        vmPaused = true;
      } catch {
        vmPaused = false;
      }
    }

    const nowMs = Date.now();
    const before = this.state.getHubSandbox(sandboxId);
    const attempts = (before?.wakeFailure?.attempts ?? 0) + 1;
    const failure: HubWakeFailure = {
      step: ctx.step,
      reason,
      at: new Date(nowMs).toISOString(),
      attempts,
      retryAfter: new Date(nowMs + wakeBackoffMs(attempts, this.wakeBackoffBaseMs, this.wakeBackoffMaxMs)).toISOString(),
      vmPaused,
    };
    const klavProxy = before ? this.klavProxyProject(before.project) !== null : false;
    const updated = this.state.updateHubSandbox(sandboxId, (s) => {
      s.phase = "sleeping";
      s.llmToken = null;
      s.mcpToken = null;
      if (klavProxy || s.klavAgentName === ctx.newKlavSandbox) s.klavAgentName = null;
      s.sleepingSince = s.sleepingSince ?? failure.at;
      s.wakeFailure = failure;
    });

    console.warn(
      `[hub] wake of sandbox ${sandboxId} failed at step ${failure.step} (attempt ${attempts}, VM ${vmPaused ? "paused" : "still running, pause retry scheduled"}, next try after ${failure.retryAfter}): ${reason}`,
    );
    if (!vmPaused) this.schedulePauseRetry(sandboxId);
    this.emitWake({
      type: "wake-failure",
      sandboxId,
      threadIds: [...(updated?.threadIds ?? [])],
      step: failure.step,
      reason,
      retryAfter: failure.retryAfter,
      attempts,
    });
    return failure;
  }

  /** Pauses a VM a failed wake left running; retries on its own until it is paused or woken. */
  private schedulePauseRetry(sandboxId: string, delayMs = this.pauseRetryMs): void {
    this.clearPauseRetry(sandboxId);
    const timer = setTimeout(() => {
      this.pauseRetries.delete(sandboxId);
      void this.retryPauseAfterFailedWake(sandboxId);
    }, delayMs);
    (timer as { unref?: () => void }).unref?.();
    this.pauseRetries.set(sandboxId, timer);
  }

  private clearPauseRetry(sandboxId: string): void {
    const timer = this.pauseRetries.get(sandboxId);
    if (timer) clearTimeout(timer);
    this.pauseRetries.delete(sandboxId);
  }

  private async retryPauseAfterFailedWake(sandboxId: string): Promise<void> {
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb || sb.phase !== "sleeping" || sb.wakeFailure?.vmPaused !== false || !this.boat.pause) return;
    if (this.inFlightWakes.has(sandboxId)) return;
    try {
      await this.boat.pause(sandboxId);
      this.state.updateHubSandbox(sandboxId, (s) => {
        if (s.wakeFailure) s.wakeFailure.vmPaused = true;
      });
      console.log(`[hub] paused sandbox ${sandboxId} left running by a failed wake`);
    } catch (err) {
      console.warn(`[hub] pause retry failed for ${sandboxId}: ${redactForLog(err)}`);
      this.schedulePauseRetry(sandboxId);
    }
  }

  async sleepHubSandbox(sandboxId: string, opts: { park?: HubParkRequest; reason?: string } = {}): Promise<void> {
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb) return;
    if (sb.phase === "sleeping" && sb.wakeFailure?.vmPaused === false) {
      return this.retryPauseAfterFailedWake(sandboxId);
    }
    if (sb.phase !== "running") return;
    if (!hasCapability(this.boat, "pause") || !this.boat.pause) {
      console.warn(`[hub] provider "${this.boat.name}" does not support pause; skipping idle sleep for ${sandboxId}`);
      return;
    }
    if (this.inFlightWakes.has(sandboxId) || this.startingWakes.has(sandboxId)) return;
    if (this.destroyingSandboxes.has(sandboxId)) return;
    const existing = this.inFlightSleeps.get(sandboxId);
    if (existing) return existing;
    const promise = this.doSleepHubSandbox(sandboxId, opts.park ?? null, opts.reason).finally(() => {
      this.inFlightSleeps.delete(sandboxId);
      const after = this.state.getHubSandbox(sandboxId);
      if (after?.phase === "running") {
        // It did not go to sleep (a park put off, a pause that failed): the VM still answers
        for (const threadId of after.threadIds) this.discardReadCache(threadId);
        this.handOffLocalVcsStreams(sandboxId);
      }
    });
    this.inFlightSleeps.set(sandboxId, promise);
    return promise;
  }

  private async doSleepHubSandbox(sandboxId: string, park: HubParkRequest | null, reason?: string): Promise<void> {
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb || sb.phase !== "running" || !this.boat.pause) return;
    const resolvedReason = reason ?? (park ? parkSleepReason(park) : IDLE_SLEEP_REASON);
    if (!park) console.log(`[hub] pausing idle sandbox ${sandboxId} (${sb.project})`);
    if (park) {
      // Checked before caching every chat's history (a refused park should cost little)...
      const early = this.parkRefusal(sb, park, await this.readVmThreadRows(sandboxId));
      if (early) {
        console.log(`[hub] not parking ${sandboxId}: ${early} — trigger: ${park.trigger}`);
        return;
      }
    }
    await this.cacheThreadProjections(sb).catch(() => {});
    if (park) {
      // ...and again last before the stop: a chat may have started meanwhile
      const refusal = this.parkRefusal(sb, park, await this.readVmThreadRows(sandboxId));
      if (refusal) {
        console.log(`[hub] not parking ${sandboxId}: ${refusal} — trigger: ${park.trigger}`);
        return;
      }
      // A parked chat is read from this copy only: without one, wait for the watchdog's next report
      const missing = this.openTopLevelThreads(sb).filter((tid) => !this.readProjectionCache(tid));
      const misses = (this.parkCacheMisses.get(sandboxId) ?? 0) + 1;
      if (missing.length > 0 && misses <= this.parkCacheRetries) {
        this.parkCacheMisses.set(sandboxId, misses);
        console.warn(`[hub] not parking ${sandboxId} yet: no copy of chat(s) ${missing.join(", ")} (try ${misses})`);
        return;
      }
      if (missing.length > 0) console.warn(`[hub] parking ${sandboxId} without a copy of chat(s) ${missing.join(", ")}`);
      this.parkCacheMisses.delete(sandboxId);
      console.log(`[hub] parking settled sandbox ${sandboxId} (${sb.project}) — trigger: ${park.trigger}`);
    }
    this.bridges.get(sandboxId)?.stop();
    this.bridges.delete(sandboxId);
    // A paused VM sends no close: end its media sockets here; the preview reconnects once it wakes
    this.media.closeSandbox(sandboxId, MEDIA_RETRY_CLOSE, "The chat's VM is asleep");
    this.invalidateSandboxNetworking(sandboxId);

    // No live credentials in a sleeping VM: stop the forwarder while its control socket still answers,
    // then end the Klav sandbox on the issuer side. The wake provisions a fresh one.
    if (this.klavProxyProject(sb.project) && this.klav) {
      await releaseVmForwarder(this.boat, sandboxId, { termTimeoutSecs: this.forwarderTermTimeoutSecs }).catch((err) => {
        console.warn(`[hub] klav-forward release before sleep failed for ${sandboxId}: ${redactForLog(err)}`);
      });
      const klavSandbox = sb.klavAgentName;
      if (klavSandbox) {
        // On failure the name stays, so the wake's revoke of a previous sandbox retries it
        const revoked = await this.klav.revokeForSandbox(klavSandbox).then(
          () => true,
          (err) => {
            console.warn(`[hub] Klav revoke before sleep failed for ${sandboxId}: ${redactForLog(err)}`);
            return false;
          },
        );
        if (revoked) {
          this.state.updateHubSandbox(sandboxId, (s) => {
            if (s.klavAgentName === klavSandbox) s.klavAgentName = null;
          });
        }
      }
    }

    await this.boat.pause(sandboxId);
    const now = new Date().toISOString();
    this.state.updateHubSandbox(sandboxId, (s) => {
      s.phase = "sleeping";
      s.llmToken = null;
      s.mcpToken = null; // immediately revoke LLM token while sleeping
      s.sleepingSince = now;
      s.sleepReason = resolvedReason;
      s.parkedAt = park ? now : null;
    });
    this.announceStoppedRuns(sandboxId);
    for (const tid of sb.threadIds) this.mcp.notifyThreadChanged(tid);
  }

  /**
   * `pull: false` skips the teardown read of provider sign-ins (a VM that cannot be reached).
   * A wake or sleep in flight finishes first (no new one starts once destroying); `duringWake` is the wake's
   * own destroy of a VM whose disk expired.
   */
  async destroyHubSandbox(
    sandboxId: string,
    reason: string,
    opts: { pull?: boolean; duringWake?: boolean } = {},
  ): Promise<void> {
    if (!this.state.getHubSandbox(sandboxId) || this.destroyingSandboxes.has(sandboxId)) return;
    this.destroyingSandboxes.add(sandboxId);
    try {
      if (!opts.duringWake) await this.settleWakeAndSleep(sandboxId);
      const sb = this.state.getHubSandbox(sandboxId);
      if (!sb) return;
      await this.doDestroyHubSandbox(sb, reason, opts.pull !== false);
    } finally {
      this.destroyingSandboxes.delete(sandboxId);
    }
  }

  private async settleWakeAndSleep(sandboxId: string): Promise<void> {
    for (;;) {
      const busy = this.inFlightWakes.get(sandboxId) ?? this.startingWakes.get(sandboxId) ?? this.inFlightSleeps.get(sandboxId);
      if (!busy) return;
      await (busy as Promise<unknown>).catch(() => {});
    }
  }

  private async doDestroyHubSandbox(sb: HubSandboxRecord, reason: string, pull: boolean): Promise<void> {
    const sandboxId = sb.sandboxId;
    console.log(`[hub] destroying sandbox ${sandboxId} (project=${sb.project}, reason=${reason})`);

    // Best effort, bounded (~10s): the CLI may have refreshed the token since it was captured
    if (pull && sb.phase === "running") {
      await this.lifecycle.providerSessions.pullBeforeDestroy(sandboxId).catch(() => {});
    }
    const { klavAgent } = this.forgetHubSandboxLocally(sb, reason);

    if (klavAgent && this.klav) {
      await this.klav.revokeForSandbox(klavAgent).catch((err) => {
        console.warn(`[hub] Klav revoke failed for ${klavAgent}:`, err);
      });
    }

    this.state.queueDelete(sandboxId, `hub:${reason}`, klavAgent);
    await this.boat.delete(sandboxId).catch((err) => {
      console.warn(`[hub] delete failed for ${sandboxId} (queued for reaper):`, err);
    });
    void this.lifecycle.reaperTick();
  }

  /**
   * The Hub's half of a destroy: forgets the sandbox (bridge, media sockets, routes, wake and settings
   * state) and removes its chats from the sidebar (`thread.removed`). Klav and Boat are left to the caller.
   */
  private forgetHubSandboxLocally(sb: HubSandboxRecord, reason: string): { klavAgent: string | null } {
    const sandboxId = sb.sandboxId;
    this.lifecycle.providerSessions.forgetSandbox(sandboxId);
    this.providerBook.forgetSandbox(sandboxId);
    this.providerSetupRouter.forgetSandbox(sandboxId);

    this.bridges.get(sandboxId)?.stop();
    this.bridges.delete(sandboxId);
    this.media.closeSandbox(sandboxId, MEDIA_GONE_CLOSE, "This chat's Boat VM no longer exists");
    this.invalidateSandboxNetworking(sandboxId);
    this.settingsReplays.delete(sandboxId);
    this.replayedSettings.delete(sandboxId);
    this.wakeStatus.delete(sandboxId);
    this.clearPauseRetry(sandboxId);
    this.parkCacheMisses.delete(sandboxId);
    this.unparkedAt.delete(sandboxId);
    this.lastRelayRepairAt.delete(sandboxId);

    // Threads may have been bound while a teardown pull ran
    const current = this.state.getHubSandbox(sandboxId) ?? sb;
    const threadIds = [...current.threadIds];
    const worktreePaths = [...current.worktreePaths];
    const klavAgent = current.klavAgentName ?? null;

    this.state.removeHubSandbox(sandboxId);
    this.mcp.recordThreadsDestroyed(threadIds, reason);
    for (const tid of threadIds) {
      // A chat moved to another VM keeps that route
      if (this.threadToSandbox.has(tid) && this.threadToSandbox.get(tid) !== sandboxId) continue;
      this.threadToSandbox.delete(tid);
      this.heldBookkeeping.delete(tid);
      this.forgetHeldTurns(tid);
      this.recordedReads.delete(tid);
      this.deleteThreadShell(tid);
      this.localThreadSubs.delete(tid);
      this.dropProjectionCache(tid);
      this.broadcastShellItem({
        kind: "thread.removed",
        sequence: this.state.nextHubSequence(),
        location: "active",
        threadId: tid,
      });
    }
    for (const wt of worktreePaths) {
      this.worktreeToSandbox.delete(wt);
    }
    for (const [attachmentId, owner] of this.attachmentToSandbox) {
      if (owner === sandboxId) this.attachmentToSandbox.delete(attachmentId);
    }
    return { klavAgent };
  }

  /**
   * The reaper found a (not parked) VM Boat no longer lists, e.g. deleted in Boat's UI: its chats
   * leave the sidebar and the Hub forgets it, as after a destroy. Nothing is left to delete in Boat.
   */
  async forgetVanishedSandbox(sandboxId: string): Promise<void> {
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb || this.destroyingSandboxes.has(sandboxId)) return;
    // A wake or sleep in flight settles it itself (a resume of a missing VM reports its disk gone)
    if (this.inFlightWakes.has(sandboxId) || this.inFlightSleeps.has(sandboxId)) return;
    this.destroyingSandboxes.add(sandboxId);
    try {
      console.warn(`[hub] sandbox ${sandboxId} (${sb.project}) no longer exists in ${this.boat.name}; removing its chat(s)`);
      const { klavAgent } = this.forgetHubSandboxLocally(sb, "vanished-remotely");
      if (klavAgent && this.klav) {
        await this.klav.revokeForSandbox(klavAgent).catch((err) => {
          console.warn(`[hub] Klav revoke failed for ${klavAgent}: ${redactForLog(err)}`);
        });
      }
    } finally {
      this.destroyingSandboxes.delete(sandboxId);
    }
  }

  /** Top-level chats on this sandbox whose run was live when the upsize stopped their VM. */
  private interruptedTopLevelThreadIds(sb: HubSandboxRecord): string[] {
    const threadIds = new Set(sb.threadIds);
    for (const [threadId] of this.threadShells) {
      if (this.threadToSandbox.get(threadId) === sb.sandboxId) threadIds.add(threadId);
    }
    return [...threadIds].filter((threadId) => {
      const row = this.threadShells.get(threadId);
      return (
        !!row &&
        !isChildThreadRow(row) &&
        row.archivedAt == null &&
        row.deletedAt == null &&
        (wasStoppedMidRun(row) || isLiveThreadRow(row))
      );
    });
  }

  /**
   * Stop (`run.interrupt`) on a chat an upsize in progress will continue: it is not continued, and
   * shows the run the upsize ended. False when no upsize continues it (the command goes on as before).
   */
  private cancelUpsizeContinue(threadId: string): boolean {
    const sbId = this.threadToSandbox.get(threadId);
    const continues = sbId ? this.upsizeProgress.get(sbId)?.continueThreadIds : undefined;
    if (!sbId || this.upsizeContinuesInFlight.has(threadId) || !continues?.delete(threadId)) return false;
    console.log(`[hub] chat ${threadId} stopped while ${sbId} scales: it will not be continued`);
    this.broadcastServedRow(threadId);
    if (this.liveLocalThreadSubs(threadId).length > 0) {
      const view = this.sleepingThreadView(threadId, sbId);
      if (view) this.pushLocalThreadSnapshot(threadId, view, !this.readProjectionCache(threadId));
    }
    return true;
  }

  /**
   * Resize one Hub sandbox in place: pause it with its whole disk, adopt the target size in Hub state,
   * resume the same sandbox, then (optionally) restart chats whose run the pause interrupted.
   * Single-flight per sandbox: simultaneous watchdog reports or API requests join the same resize.
   */
  async upsizeHubSandbox(
    sandboxId: string,
    targetSize: string,
    opts: { trigger: string; autoContinue?: boolean; force?: boolean },
  ): Promise<UpsizeResult> {
    const existing = this.inFlightUpsizes.get(sandboxId);
    if (existing) return existing;
    const promise = this.doUpsizeHubSandbox(sandboxId, targetSize, opts).finally(() => {
      if (this.inFlightUpsizes.get(sandboxId) === promise) this.inFlightUpsizes.delete(sandboxId);
    });
    this.inFlightUpsizes.set(sandboxId, promise);
    return promise;
  }

  private async doUpsizeHubSandbox(
    sandboxId: string,
    targetSize: string,
    opts: { trigger: string; autoContinue?: boolean; force?: boolean },
  ): Promise<UpsizeResult> {
    const initial = this.state.getHubSandbox(sandboxId);
    if (!initial) return { ok: false, skipped: "not-found" };
    if (initial.phase === "destroying") {
      return { ok: false, skipped: "invalid-phase", error: `Sandbox ${sandboxId} is destroying` };
    }
    if (!hasCapability(this.boat, "pause") || !this.boat.pause || !this.boat.resume) {
      return { ok: false, skipped: "unsupported-provider", error: `Provider "${this.boat.name}" does not support pause/resume` };
    }
    if (this.boat.resizable === false) {
      return { ok: false, skipped: "unsupported-provider", error: `Provider "${this.boat.name}" cannot change a sandbox's size` };
    }
    if (initial.size === targetSize) return { ok: false, skipped: "already-target-size" };
    if (!opts.force && initial.upsizedAt) return { ok: false, skipped: "already-upsized" };

    // Capture before the stop rewrites live rows to their interrupted projection.
    const interruptedTopLevelThreadIds = this.interruptedTopLevelThreadIds(initial);
    const continueThreadIds = new Set(opts.autoContinue !== false ? interruptedTopLevelThreadIds : []);
    this.upsizeProgress.set(sandboxId, { fromSize: initial.size, toSize: targetSize, trigger: opts.trigger, continueThreadIds });
    this.pushSleepingSandboxViews(sandboxId);
    // A VM already asleep showed them interrupted: they move back to Working now (a running VM's
    // stop announces them, `announceStoppedRuns`)
    if (initial.phase === "sleeping") for (const threadId of continueThreadIds) this.broadcastServedRow(threadId);

    try {
      const initialScaleReason = `Scaling VM from ${initial.size} to ${targetSize} (${opts.trigger})`;
      if (initial.phase === "running") {
        await this.sleepHubSandbox(sandboxId, { reason: initialScaleReason });
      }
      const slept = this.state.getHubSandbox(sandboxId);
      if (!slept) return { ok: false, skipped: "not-found" };
      if (slept.phase !== "sleeping") {
        return { ok: false, skipped: "invalid-phase", error: `Sandbox ${sandboxId} is ${slept.phase}, not sleeping` };
      }
      if (slept.size === targetSize) return { ok: false, skipped: "already-target-size" };
      if (!opts.force && slept.upsizedAt) return { ok: false, skipped: "already-upsized" };

      const previousSize = slept.size;
      const previousUpsizedFrom = slept.upsizedFrom ?? null;
      const previousUpsizedAt = slept.upsizedAt ?? null;
      const scaleReason = `Scaling VM from ${previousSize} to ${targetSize} (${opts.trigger})`;
      const progress = this.upsizeProgress.get(sandboxId);
      if (progress && progress.fromSize !== previousSize) {
        this.upsizeProgress.set(sandboxId, { ...progress, fromSize: previousSize });
      }
      this.state.updateHubSandbox(sandboxId, (s) => {
        if (s.phase === "sleeping") s.sleepReason = scaleReason;
      });
      this.pushSleepingSandboxViews(sandboxId);

      if (this.inFlightWakes.has(sandboxId)) {
        // A wake that started meanwhile resumes at the size it read: recording the target now would claim a size
        // the VM does not have
        return { ok: false, skipped: "invalid-phase", error: `Sandbox ${sandboxId} is waking; scale it once it is up` };
      }
      const upsizedAt = new Date().toISOString();
      console.log(`[hub] upsizing sandbox ${sandboxId} (${slept.project}) from ${previousSize} to ${targetSize} — trigger: ${opts.trigger}`);
      this.state.updateHubSandbox(sandboxId, (s) => {
        s.size = targetSize;
        s.upsizedFrom = previousSize;
        s.upsizedAt = upsizedAt;
      });

      let woken: HubSandboxRecord;
      try {
        // Boat's `stop` returns while the VM is still stopping; resuming then fails with `sandbox_stopping`.
        // Waited for after the new size is recorded, so a wake arriving meanwhile resumes at the target size.
        await this.waitForSandboxStopped(sandboxId);
        woken = await this.wakeHubSandbox(sandboxId);
      } catch (err) {
        // If Boat refuses the target size (e.g. shrink rejected or plan cap) or resume fails,
        // restore the prior size/upsize metadata so later wakes do not get stuck on the failed size.
        this.state.updateHubSandbox(sandboxId, (s) => {
          if (s.size === targetSize && s.upsizedAt === upsizedAt) {
            s.size = previousSize;
            s.upsizedFrom = previousUpsizedFrom;
            s.upsizedAt = previousUpsizedAt;
          }
        });
        throw err;
      }
      const continuedThreadIds: string[] = [];
      const continueErrors: Record<string, string> = {};
      if (opts.autoContinue !== false && interruptedTopLevelThreadIds.length > 0) {
        const bridge = await this.ensureBridgeOpen(woken, this.wakeBridgeTimeoutMs);
        for (const threadId of interruptedTopLevelThreadIds) {
          // Stopped by the person while the VM scaled (`cancelUpsizeContinue`)
          if (!continueThreadIds.has(threadId)) continue;
          const commandId = `cmd_upsize_continue_${sandboxId}_${threadId}_${upsizedAt}`;
          const messageId = `msg_upsize_continue_${sandboxId}_${threadId}_${upsizedAt}`;
          let sent = false;
          const command = {
            type: "message.dispatch",
            commandId,
            threadId,
            messageId,
            text:
              `This chat's Boat VM was automatically scaled from ${previousSize} to ${targetSize} (${opts.trigger}). ` +
              "The same sandbox disk, worktree, files, and chat history are intact. " +
              "Please run `git status`, inspect what was in progress, and continue exactly where you left off.",
            attachments: [],
            deliveryIntent: "auto",
            dispatchMode: { type: "start_immediately" },
            createdBy: "agent",
            creationSource: "mcp",
          };
          this.upsizeContinuesInFlight.add(threadId);
          try {
            const exit = await bridge.callUnary("orchestration.dispatchCommand", command, 60_000);
            if (exit._tag === "Success") {
              continuedThreadIds.push(threadId);
              sent = true;
            } else {
              const reason = formatRpcFailure(exit.cause);
              continueErrors[threadId] = reason;
              console.warn(`[hub] auto-continue dispatch failed for thread ${threadId} on ${sandboxId}: ${reason}`);
            }
          } catch (err) {
            const reason = err instanceof Error ? err.message : String(err);
            continueErrors[threadId] = reason;
            console.warn(`[hub] auto-continue dispatch failed for thread ${threadId} on ${sandboxId}: ${reason}`);
          } finally {
            this.upsizeContinuesInFlight.delete(threadId);
          }
          continueThreadIds.delete(threadId);
          // Refused: shown as the VM shows it (its run ended) right away. Sent: the VM's own row (its new
          // run) follows, so the Hub sends none (it would briefly show the ended run)
          if (!sent) this.broadcastServedRow(threadId);
        }
      }

      return {
        ok: true,
        sandboxId,
        previousSize,
        targetSize,
        upsizedAt,
        continuedThreadIds,
        continueErrors,
      };
    } finally {
      // Kept through the wake and every auto-continue dispatch: MCP waiters must never see the
      // stopped mid-run projection in between and report a premature `interrupted`.
      this.upsizeProgress.delete(sandboxId);
      this.pushSleepingSandboxViews(sandboxId);
      // Not continued (the upsize failed or stopped early): the chats it showed preparing show their ended run again
      for (const threadId of continueThreadIds) this.broadcastServedRow(threadId);
    }
  }

  async handleWatchdogEvent(payload: WatchdogEventPayload): Promise<void> {
    const sb = this.state.getHubSandbox(payload.sandboxId);
    if (!sb) return;

    switch (payload.event) {
      case "heartbeat": {
        const updated = this.state.updateHubSandbox(sb.sandboxId, (s) => {
          s.lastHeartbeatAt = new Date().toISOString();
        });
        // Observational only, and kept in memory: the facts hold command lines, never state.json
        try {
          if (updated) this.vmHealth.ingest(this.vmHealthSandbox(updated), payload.detail, Date.now());
        } catch (err) {
          console.warn(`[vm-health] heartbeat of ${sb.sandboxId} not classified: ${redactForLog(err)}`);
        }
        break;
      }

      case "all-archived":
        if (this.parksSettledChats() && this.openTopLevelThreads(sb).length > 0) {
          // Settled, not archived or deleted: keep the chat, stop its VM. Right after an unpark the
          // VM's watchdog may still report its pre-park state; the user's unsettle has not landed yet
          const unparked = this.unparkedAt.get(sb.sandboxId);
          if (unparked !== undefined && Date.now() - unparked < this.unparkHoldMs) break;
          await this.parkHubSandbox(sb.sandboxId, { trigger: "watchdog all-archived" });
        } else if (this.config.boat.archiveAction === "stop") {
          await this.sleepHubSandbox(sb.sandboxId, { reason: "Paused after all chats were archived" });
        } else {
          await this.destroyHubSandbox(sb.sandboxId, "chat-settled-or-archived");
        }
        break;

      case "idle":
        await this.sleepHubSandbox(sb.sandboxId, {
          reason:
            payload.detail?.reason === "t3-unreachable"
              ? "T3 server inside the VM became unreachable (watchdog backstop)"
              : IDLE_SLEEP_REASON,
        });
        break;

      case "overloaded": {
        const project = this.state.getAllProjects(this.config)[sb.project];
        const upsize = resolveAutoUpsizeConfig(this.config, project);
        if (!upsize) break;
        if (sb.size === upsize.to || sb.upsizedAt) break;
        const reason = typeof payload.detail?.reason === "string" ? payload.detail.reason : "unknown";
        const trigger = `watchdog overloaded:${reason}`;
        console.log(
          `[hub] sandbox ${sb.sandboxId} (${sb.project}) overloaded (${reason}); resizing ${sb.size} -> ${upsize.to}`,
          payload.detail ?? {},
        );
        await this.upsizeHubSandbox(sb.sandboxId, upsize.to, { trigger, autoContinue: upsize.autoContinue });
        break;
      }
    }
  }

  /**
   * Re-exposes a running VM's T3 port when its bridge cannot connect. Inside the VM T3 listens on
   * 127.0.0.1 only and Boat's localhost relay carries it; an in-VM `host <port>` without `--localhost`
   * drops that relay, and Boat's edge then answers 502 forever. The same `exposePort` the spawn uses
   * brings it back; the record adopts whatever endpoint it returns and the bridge reconnects to it.
   * Skipped for a VM that is sleeping, waking or being destroyed, or that Boat does not report running.
   * `bridge` repairs run at most once per `relayRepairBackoffMs`; a `close` asks once regardless.
   */
  private repairLocalhostRelay(sandboxId: string, trigger: "bridge" | "close"): Promise<boolean> {
    const existing = this.relayRepairs.get(sandboxId);
    if (existing) return existing;
    if (!this.relayRepairAllowed(sandboxId)) return Promise.resolve(false);
    const last = this.lastRelayRepairAt.get(sandboxId);
    if (trigger === "bridge" && last !== undefined && Date.now() - last < this.relayRepairBackoffMs) {
      return Promise.resolve(false);
    }
    this.lastRelayRepairAt.set(sandboxId, Date.now());
    const promise = this.doRepairLocalhostRelay(sandboxId, trigger)
      .catch((err) => {
        console.warn(`[hub] relay repair of ${sandboxId} failed: ${redactForLog(err)}`);
        return false;
      })
      .finally(() => this.relayRepairs.delete(sandboxId));
    this.relayRepairs.set(sandboxId, promise);
    return promise;
  }

  private relayRepairAllowed(sandboxId: string): boolean {
    const sb = this.state.getHubSandbox(sandboxId);
    return (
      !!sb &&
      sb.phase === "running" &&
      typeof this.boat.exposePort === "function" &&
      !this.inFlightSleeps.has(sandboxId) &&
      !this.inFlightWakes.has(sandboxId) &&
      !this.destroyingSandboxes.has(sandboxId)
    );
  }

  private async doRepairLocalhostRelay(sandboxId: string, trigger: "bridge" | "close"): Promise<boolean> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => reject(new Error(`timed out after ${this.relayRepairTimeoutMs}ms`)), this.relayRepairTimeoutMs);
    });
    try {
      // The VM's watchdog may have stopped it while the record still says running (until the reaper's next tick)
      const info = await Promise.race([this.boat.info(sandboxId), timeout]).catch(() => null);
      if (!isLiveSandboxState(info?.state)) {
        console.warn(`[hub] not repairing the relay of ${sandboxId}: ${this.boat.name} reports it ${info?.state ?? "missing"}`);
        return false;
      }
      if (!this.relayRepairAllowed(sandboxId)) return false;
      const endpoint = await Promise.race([
        this.boat.exposePort(sandboxId, 3773, { visibility: this.config.boat.hostVisibility }),
        timeout,
      ]);
      // A sleep or destroy may have started meanwhile; it owns the bridge now
      if (!this.relayRepairAllowed(sandboxId)) return false;
      const updated = this.state.updateHubSandbox(sandboxId, (s) => {
        s.upstreamUrl = endpoint.url;
        s.upstreamHeaders = endpoint.headers ?? null;
      });
      if (!updated) return false;
      const bridge = this.bridges.get(sandboxId);
      if (bridge) bridge.retarget(updated);
      else this.attachBridge(updated);
      let host = endpoint.url;
      try {
        host = new URL(endpoint.url).host;
      } catch {
        // keep the raw value
      }
      console.log(`[hub] repaired the localhost relay of ${sandboxId} (${trigger}): port 3773 exposed again at ${host}; reconnecting`);
      return true;
    } finally {
      clearTimeout(timer);
    }
  }

  private attachBridge(sb: HubSandboxRecord): void {
    this.bridges.get(sb.sandboxId)?.stop();
    const bridge = new HubVmBridge(
      sb,
      (sandboxId, items) => this.handleVmShellItems(sandboxId, items),
      (sandboxId, token) => this.urlTokenToSandbox.set(token, sandboxId),
      (sandbox, templates) => this.handleTemplatesHarvested(sandbox, templates),
      (sandboxId, providers) => this.handleVmProviderStatuses(sandboxId, providers),
      (sandboxId) => {
        this.adoptLocalProviderStreams(sandboxId);
        this.adoptKeepOpenStreams(sandboxId);
        this.adoptFanoutStreams(sandboxId);
        this.adoptDiscoveredServersStreams(sandboxId);
        this.handOffLocalVcsStreams(sandboxId);
        if (this.lastPreviewProfiles !== undefined) {
          void this.bridges.get(sandboxId)?.callUnary("preview.reportProfiles", this.lastPreviewProfiles, 10_000);
        }
        this.replaySettingsOverlay(sandboxId);
      },
      {
        reconnectMs: () => this.bridgeReconnectMs,
        onConnectFailure: (sandboxId, failures) => {
          if (failures >= this.relayRepairAfterFailures) void this.repairLocalhostRelay(sandboxId, "bridge");
        },
      },
    );
    this.bridges.set(sb.sandboxId, bridge);
    bridge.start();
  }

  private async ensureBridgeOpen(sb: HubSandboxRecord, timeoutMs = 20_000): Promise<HubVmBridge> {
    let bridge = this.bridges.get(sb.sandboxId);
    if (!bridge) {
      this.attachBridge(sb);
      bridge = this.bridges.get(sb.sandboxId)!;
    }
    await bridge.waitUntilOpen(timeoutMs);
    return bridge;
  }

  private handleVmShellItems(sandboxId: string, items: unknown[]): void {
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb) return;

    for (const raw of items) {
      if (!raw || typeof raw !== "object") continue;
      const item = raw as Record<string, unknown>;

      if (item.kind === "snapshot" && item.snapshot && typeof item.snapshot === "object") {
        const snap = item.snapshot as {
          projects?: Array<Record<string, unknown>>;
          threads?: Array<Record<string, unknown>>;
        };
        const vmProj = snap.projects?.find((p) => p.id === sb.vmProjectId);
        if (vmProj) {
          this.state.updateHub((h) => {
            h.projectTemplates[sb.project] = {
              ...(h.projectTemplates[sb.project] ?? {}),
              shell: { ...vmProj, id: sb.hubProjectId },
            };
          });
        }
        // T3 0.1.13 follows the snapshot with one that only resolves the projects' repository identity:
        // its `threads` is empty and the app keeps the threads it has, so it neither lists nor removes chats
        if ("resolvedRepositoryIdentityRoots" in item) continue;
        const listed = new Set<string>();
        for (const t of snap.threads ?? []) {
          let rewritten = rewriteProjectIds(t, sb.vmProjectId, sb.hubProjectId) as Record<string, unknown>;
          const tid = String(rewritten.id ?? "");
          if (!tid) continue;
          listed.add(tid);
          if (this.skipVmShellItem(tid)) continue;
          // Commands recorded while the VM slept and not delivered yet: the Hub's recorded state wins
          const overlaid = this.withQueuedCommands(sandboxId, tid, rewritten);
          if (!overlaid) continue;
          rewritten = overlaid;
          const previous = this.threadShells.get(tid);
          this.bindThreadToSandbox(tid, sandboxId);
          this.setThreadShell(tid, rewritten);
          if (typeof rewritten.worktreePath === "string" && rewritten.worktreePath) {
            this.bindWorktreeToSandbox(rewritten.worktreePath, sandboxId);
          }
          // New, or a row the Hub restored while the VM was down: the VM's live row wins (also over
          // the ended run the Hub showed while it was stopped, even when the stored row is the same)
          if (!previous || JSON.stringify(previous) !== JSON.stringify(rewritten) || wasStoppedMidRun(previous)) {
            this.broadcastShellItem({
              kind: "thread.updated",
              sequence: this.state.nextHubSequence(),
              location: "active",
              thread: this.servedShellRow(tid, rewritten),
            });
          }
        }
        // The snapshot lists every active thread of this VM (the bridge asks without `omitOlderSettled`
        // or `omitIdleSubagents`): a chat it no longer lists was archived or deleted while the Hub
        // was not listening. A trimmed snapshot (`olderSettled` set) proves nothing, so it removes none.
        const complete = !("olderSettled" in (item.snapshot as Record<string, unknown>));
        for (const tid of complete ? (this.state.getHubSandbox(sandboxId)?.threadIds ?? []) : []) {
          if (listed.has(tid) || this.pendingThreads.has(tid) || !this.threadShells.has(tid)) continue;
          this.deleteThreadShell(tid);
          this.broadcastShellItem({ kind: "thread.removed", sequence: this.state.nextHubSequence(), location: "active", threadId: tid });
        }
      } else if (item.kind === "thread.updated" && item.thread && typeof item.thread === "object") {
        let rewritten = rewriteProjectIds(item.thread, sb.vmProjectId, sb.hubProjectId) as Record<string, unknown>;
        const tid = String(rewritten.id ?? "");
        if (!tid || this.skipVmShellItem(tid)) continue;
        if (item.location !== "archive") {
          const overlaid = this.withQueuedCommands(sandboxId, tid, rewritten);
          if (!overlaid) continue;
          rewritten = overlaid;
        }
        this.bindThreadToSandbox(tid, sandboxId);
        // An archived thread leaves the active list (the merged snapshot's `threads`)
        if (item.location === "archive") this.deleteThreadShell(tid);
        else this.setThreadShell(tid, rewritten);
        if (typeof rewritten.worktreePath === "string" && rewritten.worktreePath) {
          this.bindWorktreeToSandbox(rewritten.worktreePath, sandboxId);
        }
        this.broadcastShellItem({
          kind: "thread.updated",
          sequence: this.state.nextHubSequence(),
          location: item.location ?? "active",
          thread: this.servedShellRow(tid, rewritten),
        });
      } else if (item.kind === "thread.removed" && typeof item.threadId === "string") {
        if (item.location !== "archive") this.deleteThreadShell(item.threadId);
        this.broadcastShellItem({
          kind: "thread.removed",
          sequence: this.state.nextHubSequence(),
          location: item.location ?? "active",
          threadId: item.threadId,
        });
      }
    }
  }

  /**
   * A failed chat keeps the Hub's row even if its VM (being destroyed) still reports the thread.
   * A booting chat the VM already lists is not launched again.
   */
  private skipVmShellItem(threadId: string): boolean {
    const pending = this.pendingThreads.get(threadId);
    if (!pending) return false;
    if (pending.record.phase === "failed") return true;
    pending.seenOnVm = true;
    return false;
  }

  /** Sends the Hub's current provider list to every client subscribed to `subscribeServerConfig`. */
  private broadcastProviderStatuses(): void {
    const cfg = this.buildHubServerConfig();
    for (const client of this.clients) {
      for (const [, sub] of client.data.localStreams) {
        if (sub.tag === "subscribeServerConfig") {
          sendRpcFrame(client, {
            _tag: "Chunk",
            requestId: sub.rawId,
            values: [{ version: 1, type: "providerStatuses", payload: { providers: cfg.providers } }],
          });
        }
      }
    }
  }

  /**
   * Replaces only `serverConfig.providers` in Hub state and broadcasts it. No-op when unchanged or
   * when no config was harvested yet (the bridge folds live statuses into its first harvest).
   * A VM's list goes through `ProviderStatusBook.merge` first, so a less informed VM does not erase
   * a status another live VM confirmed.
   */
  private applyProviderStatuses(providers: unknown[]): boolean {
    const current = this.state.getHub()?.serverConfig;
    if (!current || typeof current !== "object") return false;
    if (JSON.stringify(current.providers) === JSON.stringify(providers)) return false;
    this.state.updateHub((h) => {
      if (h.serverConfig && typeof h.serverConfig === "object") {
        h.serverConfig = { ...h.serverConfig, providers };
      }
    });
    this.broadcastProviderStatuses();
    return true;
  }

  private handleVmProviderStatuses(sandboxId: string, providers: unknown[]): void {
    const sb = this.state.getHubSandbox(sandboxId);
    if (!sb) return;
    this.applyProviderStatuses(this.mergeVmProviders(sandboxId, providers));
    this.observeProviderSessions(sb, providers);
  }

  /** Records a VM's provider list and returns it merged with what other live VMs confirmed. */
  private mergeVmProviders(sandboxId: string, providers: unknown[]): unknown[] {
    return this.providerBook.merge(sandboxId, providers, (id) => this.isLiveSandbox(id));
  }

  /** Feeds a booted VM's provider list to the session store (capture on `authenticated`). */
  private observeProviderSessions(sb: HubSandboxRecord, providers: unknown[]): void {
    // Records only exist once provisioning finished; skip VMs that are not live
    if (sb.phase !== "running" || this.destroyingSandboxes.has(sb.sandboxId)) return;
    this.lifecycle.providerSessions.observe(sb.sandboxId, providers, sb.createdAt);
  }

  /**
   * Re-checks one provider on the VM it was injected into and caches the answer. Never throws.
   * `refreshModels` makes T3 open a short session, which is what checks the sign-in: Antigravity's
   * plain health check never does, so without it the VM keeps reporting "not checked yet" (auth
   * `unknown`, no models) until a chat starts a session there.
   */
  private refreshInjectedProvider(sandboxId: string, instanceId: string): void {
    const bridge = this.bridges.get(sandboxId);
    if (!bridge) return;
    const input = { instanceId, refreshModels: true };
    void bridge
      .callUnary("server.refreshProviders", input, 150_000)
      .then((exit) => {
        if (exit._tag !== "Success" || !exit.value || typeof exit.value !== "object") {
          console.warn(`[sessions] refresh of ${instanceId} on ${sandboxId} after injection did not succeed`);
          return;
        }
        if (!this.state.getHubSandbox(sandboxId)) return;
        const value = exit.value as Record<string, unknown>;
        this.cacheRefreshedProviders(sandboxId, input, value);
        if (Array.isArray(value.providers)) {
          const sb = this.state.getHubSandbox(sandboxId);
          if (sb) this.observeProviderSessions(sb, value.providers);
        }
      })
      .catch(() => {});
  }

  /**
   * Forwards `server.refreshProviders` to a live VM and caches its answer. Returns null with no
   * open VM bridge or when the forward fails, so the caller replies from the Hub cache.
   */
  private async forwardRefreshProviders(payload: unknown): Promise<Record<string, unknown> | null> {
    const bridge = this.state
      .listHubSandboxes()
      .filter((s) => s.phase === "running")
      .map((s) => this.bridges.get(s.sandboxId))
      .find((b) => b?.isOpen());
    if (!bridge) return null;
    const input = payload && typeof payload === "object" ? (payload as Record<string, unknown>) : {};
    // Antigravity validation alone can take ~90s on a VM
    const exit = await bridge.callUnary("server.refreshProviders", input, 150_000);
    if (exit._tag !== "Success" || !exit.value || typeof exit.value !== "object") return null;
    const value = exit.value as Record<string, unknown>;
    return this.cacheRefreshedProviders(bridge.sandbox.sandboxId, input, value);
  }

  /**
   * Merges a `server.refreshProviders` reply from a VM into the Hub's cached provider list. Returns
   * the reply with that VM's list merged like a status report (`mergeVmProviders`).
   */
  private cacheRefreshedProviders(
    sandboxId: string,
    input: Record<string, unknown>,
    value: Record<string, unknown>,
  ): Record<string, unknown> {
    const raw = value.providers;
    // An empty reply (omitProviders / modelCatalogOnly) and per-cwd snapshots are not the machine list
    if (Array.isArray(raw) && raw.length > 0 && input.cwd === undefined) {
      const replied = this.mergeVmProviders(sandboxId, raw);
      if (replied !== raw) value = { ...value, providers: replied };
      const cached = this.state.getHub()?.serverConfig?.providers;
      let next: unknown[] = replied;
      if (typeof input.instanceId === "string" && Array.isArray(cached)) {
        const byId = new Map<unknown, unknown>();
        for (const p of replied) byId.set((p as { instanceId?: unknown } | null)?.instanceId, p);
        next = cached.map((p) => {
          const id = (p as { instanceId?: unknown } | null)?.instanceId;
          if (!byId.has(id)) return p;
          const replacement = byId.get(id);
          byId.delete(id);
          return replacement;
        });
        next.push(...byId.values());
      }
      this.applyProviderStatuses(next);
    }
    return value;
  }

  private handleTemplatesHarvested(
    sandbox: HubSandboxRecord,
    templates: { serverConfig?: Record<string, unknown>; lifecycleEvents?: unknown[]; vcsRefs?: unknown },
  ): void {
    let changed = false;
    // The harvested list is this VM's report: merged like any other, so it does not erase another VM's
    let serverConfig = templates.serverConfig;
    if (serverConfig && Array.isArray(serverConfig.providers)) {
      const merged = this.mergeVmProviders(sandbox.sandboxId, serverConfig.providers);
      if (merged !== serverConfig.providers) serverConfig = { ...serverConfig, providers: merged };
    }
    this.state.updateHub((h) => {
      if (serverConfig) {
        const replayed = this.replayedSettings.get(sandbox.sandboxId);
        h.serverConfig = replayed
          ? { ...serverConfig, settings: replayed }
          : this.withSettingsOverlay(serverConfig, h.settingsOverlay);
        changed = true;
      }
      if (templates.lifecycleEvents && templates.lifecycleEvents.length > 0) {
        h.lifecycleEvents = templates.lifecycleEvents;
        changed = true;
      }
    });
    if (changed && templates.serverConfig) {
      // Push updated real ServerConfig to any already-connected clients
      this.broadcastProviderStatuses();
      const settings = this.state.getHub()?.serverConfig?.settings;
      if (isFullServerSettings(settings)) this.broadcastSettings(settings);
    }
    // The first snapshot is not sent to onProviderStatuses; a VM may already be signed in (e.g. after a Hub restart)
    const providers = templates.serverConfig?.providers;
    const live = this.state.getHubSandbox(sandbox.sandboxId);
    if (live && Array.isArray(providers)) this.observeProviderSessions(live, providers);
    // Refresh this project's refs from the VM's own T3 (newer than a bake's), keeping what every chat shares
    const project = this.state.getAllProjects(this.config)[sandbox.project];
    const bridge = this.bridges.get(sandbox.sandboxId);
    if (project && bridge?.isOpen()) {
      void bridge.callUnary("vcs.listRefs", { cwd: project.workdir }).then((res) => {
        const vcsRefs = res._tag === "Success" ? templateVcsRefs(res.value) : null;
        if (vcsRefs) {
          const defaultBranch = defaultBranchOfRefs(vcsRefs);
          this.state.updateHub((h) => {
            h.projectTemplates[sandbox.project] = {
              ...(h.projectTemplates[sandbox.project] ?? {}),
              vcsRefs,
              ...(defaultBranch ? { defaultBranch } : {}),
            };
          });
        }
      });
    }
  }

  /**
   * A VM's settings snapshot with the user's overlay applied. The snapshot can predate the overlay
   * replay (boot cache, or a VM resumed from an old disk), so it never overwrites newer changes.
   */
  private withSettingsOverlay(
    serverConfig: Record<string, unknown>,
    overlay: Parameters<typeof applySettingsOverlay>[1],
  ): Record<string, unknown> {
    if (isEmptySettingsOverlay(overlay) || !isFullServerSettings(serverConfig.settings)) return serverConfig;
    return { ...serverConfig, settings: applySettingsOverlay(serverConfig.settings, overlay) };
  }

  private handleUpdateSettings(ws: ServerWebSocket<HubWsData>, reqId: string | number, payload: unknown): Promise<void> {
    const run = this.settingsQueue.then(() => this.runUpdateSettings(ws, reqId, payload));
    this.settingsQueue = run.catch(() => {});
    return run.catch((err) => {
      console.error(`[hub] settings update failed: ${err instanceof Error ? err.name : "error"}`);
      sendRpcExitFailure(ws, reqId, "Settings update failed");
    });
  }

  /**
   * `server.updateSettings`: forwards the update to every running VM and answers with the first
   * VM's result (T3 applied it there). With no VM, applies it to the Hub's copy. Either way it is
   * recorded in the overlay that new VMs replay, and pushed to `subscribeServerConfig` clients.
   */
  private async runUpdateSettings(ws: ServerWebSocket<HubWsData>, reqId: string | number, payload: unknown): Promise<void> {
    const parsed = parseSettingsUpdate(payload);
    if (!parsed.ok) {
      // A T3 server answers a payload its schema rejects with a defect, not a typed error
      sendRpcExitFailure(ws, reqId, parsed.message);
      return;
    }
    const input = parsed.value;
    const current = this.buildHubServerConfig().settings;
    const mutation = input.providerInstanceMutation;
    if (
      mutation?.operation === "create" &&
      isFullServerSettings(current) &&
      Object.hasOwn(current.providerInstances as Record<string, unknown>, mutation.instanceId)
    ) {
      sendRpcExitFail(ws, reqId, {
        _tag: "ServerSettingsError",
        settingsPath: VM_SETTINGS_PATH,
        operation: "create-provider-instance",
        providerInstanceId: mutation.instanceId,
      });
      return;
    }

    const summary = describeSettingsUpdate(input);
    const forwarded = forwardableSettingsUpdate(input);
    const bridges = this.openRunningBridges();
    // Sent to every VM before awaiting any, so each VM sees updates in the order the Hub received them
    const calls = bridges.map((b) => ({
      bridge: b,
      exit: b.callUnary(
        "server.updateSettings",
        rewriteProjectIdsAndKeys(forwarded, b.sandbox.hubProjectId, b.sandbox.vmProjectId),
        15_000,
      ),
    }));
    for (const { bridge, exit } of calls.slice(1)) {
      void exit.then((res) => {
        if (res._tag !== "Success") console.warn(`[hub] settings update ${summary} not applied on ${bridge.sandbox.sandboxId}`);
      });
    }

    let settings: Record<string, unknown> | null = null;
    const primary = calls[0];
    if (primary) {
      const res = await primary.exit;
      if (res._tag === "Success" && isFullServerSettings(res.value)) {
        settings = rewriteProjectIdsAndKeys(res.value, primary.bridge.sandbox.vmProjectId, primary.bridge.sandbox.hubProjectId) as Record<
          string,
          unknown
        >;
      } else if (res._tag === "Failure" && !isHubTransportFailure(res.cause)) {
        // The VM's T3 rejected it: pass its error through unchanged and record nothing
        console.warn(`[hub] settings update ${summary} rejected by ${primary.bridge.sandbox.sandboxId}`);
        sendRpcFrame(ws, { _tag: "Exit", requestId: reqId, exit: { _tag: "Failure", cause: res.cause } });
        return;
      }
    }
    const applyLocally = settings === null;
    if (applyLocally) {
      if (!isFullServerSettings(current)) {
        // Nothing to apply the patch to before any VM has booted once
        sendRpcExitFail(ws, reqId, { _tag: "ServerSettingsError", settingsPath: VM_SETTINGS_PATH, operation: "read-file" });
        return;
      }
      settings = applySettingsUpdate(current, input);
    }

    const before = isFullServerSettings(current) ? current : {};
    this.state.updateHub((h) => {
      h.settingsOverlay = recordSettingsUpdate(h.settingsOverlay, input, before);
      if (h.serverConfig && typeof h.serverConfig === "object") {
        h.serverConfig = { ...h.serverConfig, settings };
      }
    });
    console.log(`[hub] settings update ${summary} applied (${applyLocally ? "Hub copy only, no VM" : `${calls.length} VM(s)`})`);
    if (applyLocally) {
      // No VM reports provider status: show the switch's effect right away, as T3 does
      const providers = providersWithInstanceEnabled(this.state.getHub()?.serverConfig?.providers, mutation);
      if (providers) this.applyProviderStatuses(providers);
    }
    this.broadcastSettings(settings!);
    sendRpcExitSuccess(ws, reqId, settings);
  }

  /** Sends `settingsUpdated` to every client subscribed to `subscribeServerConfig`, as T3 does. */
  private broadcastSettings(settings: Record<string, unknown>): void {
    for (const client of this.clients) {
      for (const [, sub] of client.data.localStreams) {
        if (sub.tag === "subscribeServerConfig") {
          sendRpcFrame(client, {
            _tag: "Chunk",
            requestId: sub.rawId,
            values: [{ version: 1, type: "settingsUpdated", payload: { settings } }],
          });
        }
      }
    }
  }

  private openRunningBridges(): HubVmBridge[] {
    return this.state
      .listHubSandboxes()
      .filter((s) => s.phase === "running" && !this.destroyingSandboxes.has(s.sandboxId))
      .map((s) => this.bridges.get(s.sandboxId))
      .filter((b): b is HubVmBridge => !!b?.isOpen());
  }

  /**
   * Replays the settings overlay on a VM whose bridge just opened (spawn, resume, reconnect or Hub
   * restart). Queued with settings updates so a replay never lands after a newer change.
   */
  private replaySettingsOverlay(sandboxId: string): void {
    this.replayedSettings.delete(sandboxId);
    const calls: SettingsUpdateInput[] = overlayReplayCalls(this.state.getHub()?.settingsOverlay);
    if (calls.length === 0) {
      this.settingsReplays.delete(sandboxId);
      return;
    }
    const run = this.settingsQueue.then(async () => {
      const bridge = this.bridges.get(sandboxId);
      if (!bridge?.isOpen()) return;
      // Re-read under the queue: an update may have landed since the bridge opened
      const latest = overlayReplayCalls(this.state.getHub()?.settingsOverlay);
      const exits = latest.map((call) =>
        bridge.callUnary(
          "server.updateSettings",
          rewriteProjectIdsAndKeys(call, bridge.sandbox.hubProjectId, bridge.sandbox.vmProjectId),
          15_000,
        ),
      );
      const results = await Promise.all(exits);
      const failed = results.filter((r) => r._tag !== "Success").length;
      if (failed > 0) console.warn(`[hub] settings replay on ${sandboxId}: ${failed} of ${results.length} call(s) failed`);
      else console.log(`[hub] settings replay on ${sandboxId}: ${results.length} call(s) applied`);
      // The last reply holds every replayed change as the VM's T3 applied it (redacted by T3)
      const last = results.filter((r) => r._tag === "Success").at(-1);
      if (last?._tag !== "Success" || !isFullServerSettings(last.value) || this.bridges.get(sandboxId) !== bridge) return;
      const settings = rewriteProjectIdsAndKeys(last.value, bridge.sandbox.vmProjectId, bridge.sandbox.hubProjectId) as Record<string, unknown>;
      this.replayedSettings.set(sandboxId, settings);
      // A harvest that lands later uses this too, instead of the VM's pre-replay snapshot
      this.state.updateHub((h) => {
        if (h.serverConfig && typeof h.serverConfig === "object") h.serverConfig = { ...h.serverConfig, settings };
      });
      this.broadcastSettings(settings);
    });
    this.settingsQueue = run.catch(() => {});
    this.settingsReplays.set(
      sandboxId,
      run.catch(() => {}),
    );
  }

  /** Waits (bounded) for a VM's overlay replay so the user never sees it with stale settings. */
  private async settingsReplayDone(sandboxId: string): Promise<void> {
    const replay = this.settingsReplays.get(sandboxId);
    if (!replay) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    await Promise.race([replay, new Promise<void>((r) => (timer = setTimeout(r, 30_000)))]);
    clearTimeout(timer);
  }

  private broadcastShellItem(item: Record<string, unknown>): void {
    for (const client of this.clients) {
      for (const [, sub] of client.data.localStreams) {
        if (sub.tag === "orchestration.subscribeShell") {
          sendRpcFrame(client, { _tag: "Chunk", requestId: sub.rawId, values: [item] });
        }
      }
    }
  }

  private bindThreadToSandbox(threadId: string, sandboxId: string): void {
    // A chat lives on one VM: a previous record stops listing it
    const previous = this.threadToSandbox.get(threadId);
    if (previous && previous !== sandboxId) {
      this.state.updateHubSandbox(previous, (s) => {
        s.threadIds = s.threadIds.filter((id) => id !== threadId);
      });
    }
    this.threadToSandbox.set(threadId, sandboxId);
    this.state.updateHubSandbox(sandboxId, (s) => {
      if (!s.threadIds.includes(threadId)) s.threadIds.push(threadId);
    });
    // A row the Hub showed before the binding (a booting chat) is stored once the chat has its VM
    const row = this.threadShells.get(threadId);
    if (row) this.shellStore.save(threadId, row);
  }

  private bindWorktreeToSandbox(worktreePath: string, sandboxId: string): void {
    this.worktreeToSandbox.set(worktreePath, sandboxId);
    this.state.updateHubSandbox(sandboxId, (s) => {
      if (!s.worktreePaths.includes(worktreePath)) s.worktreePaths.push(worktreePath);
    });
  }

  private projectKeyFromHubId(hubProjectId: string): string | null {
    const hub = this.state.getHub();
    if (!hub) return null;
    for (const [k, v] of Object.entries(hub.projectIds)) {
      if (v === hubProjectId) return k;
    }
    return null;
  }

  private projectKeyFromWorkdir(cwd: string): string | null {
    for (const [k, p] of Object.entries(this.state.getAllProjects(this.config))) {
      if (cwd === p.workdir || cwd.startsWith(`${p.workdir}/`)) return k;
    }
    return null;
  }

  private publishWorktreeSetup(threadId: string, snapshot: WorktreeSetupSnapshotState): void {
    this.worktreeSetupSnapshots.set(threadId, snapshot);
    const subs = this.worktreeSetupSubs.get(threadId);
    if (subs) {
      for (const sub of subs) {
        sendRpcFrame(sub.ws, { _tag: "Chunk", requestId: sub.reqId, values: [snapshot] });
      }
    }
    if (snapshot.phase === "done" || snapshot.phase === "failed") {
      setTimeout(() => {
        if (this.worktreeSetupSnapshots.get(threadId)?.sequence === snapshot.sequence) {
          this.worktreeSetupSnapshots.delete(threadId);
        }
      }, 30_000);
    }
  }

  private removeWorktreeSetupSub(ws: ServerWebSocket<HubWsData>, reqKey: string): void {
    for (const [tid, subs] of this.worktreeSetupSubs) {
      for (const sub of subs) {
        if (sub.ws === ws && sub.reqKey === reqKey) {
          subs.delete(sub);
        }
      }
      if (subs.size === 0) this.worktreeSetupSubs.delete(tid);
    }
  }

  private removeWorktreeSetupSubsForWs(ws: ServerWebSocket<HubWsData>): void {
    for (const [tid, subs] of this.worktreeSetupSubs) {
      for (const sub of subs) {
        if (sub.ws === ws) subs.delete(sub);
      }
      if (subs.size === 0) this.worktreeSetupSubs.delete(tid);
    }
  }

  private broadcastProjectClones(): void {
    const list = Array.from(this.activeProjectClones.values());
    for (const client of this.clients) {
      for (const [, sub] of client.data.localStreams) {
        if (sub.tag === "subscribeProjectClones") {
          sendRpcFrame(client, { _tag: "Chunk", requestId: sub.rawId, values: [list] });
        }
      }
    }
  }

  private async handleServerSelfUpdate(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    tag: "server.updateServer" | "server.updateServerWithProgress",
    payload: Record<string, unknown>,
  ): Promise<void> {
    const targetVersion =
      typeof payload.targetVersion === "string" && payload.targetVersion.trim()
        ? payload.targetVersion.trim()
        : this.config.t3.version;
    const channel =
      payload.channel === "nightly" || payload.channel === "stable"
        ? payload.channel
        : targetVersion.includes("nightly")
          ? "nightly"
          : this.config.t3.channel;
    const isStream = tag === "server.updateServerWithProgress";
    const sendProgress = (stage: SelfUpdateStage) => {
      if (isStream) {
        sendRpcFrame(ws, { _tag: "Chunk", requestId: reqId, values: [{ type: "progress", stage }] });
      }
    };

    // A request for a version already queued or running joins that round and gets its outcome
    const joined = this.selfUpdateRuns.get(targetVersion);
    if (joined) console.log(`[hub] T3 UI requested server update -> ${targetVersion}; joining the round in progress`);
    const run = joined ?? this.startSelfUpdateRun(targetVersion, channel);
    if (run.stage) sendProgress(run.stage);
    run.listeners.add(sendProgress);
    const outcome = await run.done;
    run.listeners.delete(sendProgress);

    if (!outcome.ok) {
      sendRpcExitFail(ws, reqId, { _tag: "ServerSelfUpdateError", reason: outcome.reason });
    } else if (isStream) {
      sendRpcFrame(ws, { _tag: "Chunk", requestId: reqId, values: [{ type: "complete", result: outcome.result }] });
      sendRpcExitSuccess(ws, reqId, undefined);
    } else {
      sendRpcExitSuccess(ws, reqId, outcome.result);
    }
  }

  /** Queues a self-update round behind any other version's round; registered before the first await so duplicates join it. */
  private startSelfUpdateRun(targetVersion: string, channel: "stable" | "nightly"): SelfUpdateRun {
    const run: SelfUpdateRun = { stage: null, listeners: new Set(), done: Promise.resolve({ ok: false, reason: "not started" }) };
    const setStage = (stage: SelfUpdateStage) => {
      run.stage = stage;
      for (const listener of run.listeners) listener(stage);
    };
    run.done = this.selfUpdateQueue
      .then(() => this.runSelfUpdate(targetVersion, channel, setStage))
      .then(
        (result): SelfUpdateOutcome => ({ ok: true, result }),
        (err): SelfUpdateOutcome => {
          // ServerSelfUpdateError.reason must be non-empty
          const reason = (err instanceof Error ? err.message : String(err)).trim() || "Golden snapshot rebake failed";
          console.warn(`[hub] server update to T3 ${targetVersion} failed: ${reason}`);
          return { ok: false, reason };
        },
      )
      .finally(() => this.selfUpdateRuns.delete(targetVersion));
    this.selfUpdateRuns.set(targetVersion, run);
    this.selfUpdateQueue = run.done;
    return run;
  }

  /** Resolves once any in-flight background project rebakes from a self-update have settled. */
  waitForSelfUpdateProjectBakes(): Promise<void> {
    return this.selfUpdateBg?.done ?? Promise.resolve();
  }

  private async runSelfUpdate(
    targetVersion: string,
    channel: "stable" | "nightly",
    setStage: (stage: SelfUpdateStage) => void,
  ): Promise<SelfUpdateResult> {
    const result = { targetVersion, method: "boot-service" as const };
    const projectTargets = this.selfUpdateProjectTargets();
    const baseReady = this.isTargetBakedForSelfUpdate("base", targetVersion);

    if (baseReady) {
      this.applyServerVersion(targetVersion, channel);
      const staleProjects = projectTargets.filter((name) => !this.isTargetBakedForSelfUpdate(name, targetVersion));
      if (staleProjects.length === 0) {
        console.log(`[hub] T3 UI requested server update -> ${targetVersion}; every golden snapshot already has it`);
        return result;
      }
      const prevMarker = this.state.getHub()?.selfUpdate;
      const bakes: Record<string, string> = prevMarker?.version === targetVersion ? { ...prevMarker.bakes } : {};
      const baseBakedAt = this.state.getBake("base")?.bakedAt;
      if (baseBakedAt) bakes.base = baseBakedAt;
      for (const name of projectTargets) {
        if (this.isTargetBakedForSelfUpdate(name, targetVersion)) {
          const bakedAt = this.state.getBake(name)?.bakedAt;
          if (bakedAt) bakes[name] = bakedAt;
        }
      }
      this.state.updateHub((h) => {
        h.selfUpdate = {
          version: targetVersion,
          channel,
          completedAt: prevMarker?.version === targetVersion ? prevMarker.completedAt : new Date().toISOString(),
          fromConfigVersion: this.initialConfigT3Version,
          bakes,
        };
      });
      const toSchedule =
        this.selfUpdateBg?.version === targetVersion
          ? staleProjects.filter((name) => !this.selfUpdateBg!.inFlight.has(name))
          : staleProjects;
      if (toSchedule.length > 0) {
        console.log(
          `[hub] T3 UI requested server update -> ${targetVersion}; base already ready, rebaking ${toSchedule.length} project snapshot(s) in background`,
        );
        this.startSelfUpdateProjectBakes(targetVersion, channel, toSchedule);
      } else {
        console.log(`[hub] T3 UI requested server update -> ${targetVersion}; base ready, project rebakes already in progress`);
      }
      return result;
    }

    // Abort any older version's background project rebakes before spinning up the new base VM
    this.cancelSelfUpdateProjectBakes();

    console.log(`[hub] T3 UI requested server update -> ${targetVersion} (${channel}); baking base snapshot`);
    setStage("downloading");
    await this.lifecycle.bake("base", { t3Version: targetVersion, t3Channel: channel });
    const bakes: Record<string, string> = {};
    const baseBakedAt = this.state.getBake("base")?.bakedAt;
    if (baseBakedAt) bakes.base = baseBakedAt;

    // Apply version and finish the RPC as soon as base is ready: fresh VMs booted from a not-yet-rebaked
    // project snapshot auto-install this exact T3 binary on boot, while project snapshots rebake in parallel.
    this.applyServerVersion(targetVersion, channel);
    setStage("installing");
    this.state.updateHub((h) => {
      h.selfUpdate = {
        version: targetVersion,
        channel,
        completedAt: new Date().toISOString(),
        fromConfigVersion: this.initialConfigT3Version,
        bakes,
      };
    });

    if (projectTargets.length > 0) {
      console.log(
        `[hub] base snapshot updated to T3 ${targetVersion}; rebaking ${projectTargets.length} project snapshot(s) in background (concurrency=${this.selfUpdateBakeConcurrency})`,
      );
      this.startSelfUpdateProjectBakes(targetVersion, channel, projectTargets);
    } else {
      console.log(`[hub] golden snapshot updated to T3 ${targetVersion}`);
    }
    return result;
  }

  /** Cancels any in-flight background project rebakes (e.g. a newer self-update arrived or Hub is stopping). */
  private cancelSelfUpdateProjectBakes(): void {
    if (!this.selfUpdateBg) return;
    this.selfUpdateBg.controller.abort();
    this.selfUpdateBg = null;
  }

  /** Rebakes project snapshots in the background with bounded parallelism using the fast project bake path. */
  private startSelfUpdateProjectBakes(
    version: string,
    channel: "stable" | "nightly",
    targets: string[],
  ): void {
    if (targets.length === 0) return;
    if (this.selfUpdateBg && this.selfUpdateBg.version !== version) {
      this.cancelSelfUpdateProjectBakes();
    }
    const bg =
      this.selfUpdateBg ??
      (this.selfUpdateBg = {
        version,
        controller: new AbortController(),
        inFlight: new Set<string>(),
        done: Promise.resolve(),
      });

    const queue = targets.filter((name) => !bg.inFlight.has(name));
    if (queue.length === 0) return;
    for (const name of queue) bg.inFlight.add(name);

    const total = queue.length;
    let completed = 0;
    let failed = 0;
    const concurrency = Math.max(1, Math.min(Math.floor(this.selfUpdateBakeConcurrency) || 1, queue.length));

    const worker = async () => {
      while (queue.length > 0 && !bg.controller.signal.aborted) {
        const name = queue.shift()!;
        try {
          await this.lifecycle.bake(name, {
            t3Version: version,
            t3Channel: channel,
            fastProjectBake: true,
            signal: bg.controller.signal,
          });
          if (!bg.controller.signal.aborted) {
            completed += 1;
            const bakedAt = this.state.getBake(name)?.bakedAt;
            if (bakedAt) {
              this.state.updateHub((h) => {
                if (h.selfUpdate?.version === version) {
                  h.selfUpdate.bakes[name] = bakedAt;
                }
              });
            }
            console.log(`[hub] background project rebake (${completed}/${total}): "${name}" updated to T3 ${version}`);
          }
        } catch (err) {
          if (err instanceof BakeCancelledError || bg.controller.signal.aborted) {
            console.log(`[hub] background project rebake cancelled for "${name}"`);
          } else {
            failed += 1;
            const reason = err instanceof Error ? err.message : String(err);
            console.warn(`[hub] background project rebake failed for "${name}" (${version}): ${reason}`);
          }
        } finally {
          bg.inFlight.delete(name);
        }
      }
      // Drop any targets that never started because the wave was aborted
      for (const remaining of queue.splice(0)) bg.inFlight.delete(remaining);
    };

    const wave = Promise.all(Array.from({ length: concurrency }, () => worker())).then(() => {
      if (!bg.controller.signal.aborted) {
        console.log(
          `[hub] background project rebake wave for T3 ${version} finished (${completed}/${total} succeeded${failed > 0 ? `, ${failed} failed` : ""})`,
        );
      }
      if (this.selfUpdateBg === bg && bg.inFlight.size === 0) {
        this.selfUpdateBg = null;
      }
    });
    bg.done = bg.done.then(() => wave);
  }

  /** Projects whose own snapshot a self-update rebakes (the rest boot from base-t3). */
  private selfUpdateProjectTargets(): string[] {
    return Object.entries(this.state.getAllProjects(this.config))
      .filter(([, proj]) => proj.snapshot !== this.config.boat.baseSnapshot)
      .map(([name]) => name);
  }

  /**
   * True when `target`'s current snapshot already carries `targetVersion`, either via our persisted
   * self-update marker or via its recorded `t3Version` (so restarts mid-update don't re-bake finished snapshots).
   */
  private isTargetBakedForSelfUpdate(target: string, targetVersion: string): boolean {
    const bake = this.state.getBake(target);
    if (!bake) return false;
    const marker = this.state.getHub()?.selfUpdate;
    if (marker && marker.version === targetVersion && marker.bakes[target] === bake.bakedAt) {
      return true;
    }
    const matchesVersion = bake.t3Version === targetVersion || bake.t3Version === `t3 v${targetVersion}`;
    if (!matchesVersion) return false;
    if (target === "base") return true;
    const baseBake = this.state.getBake("base");
    return !baseBake || bake.bakedAt >= baseBake.bakedAt;
  }

  /**
   * The exact T3 version a woken VM should run: the one fresh chats get. An exact `t3.version` (set
   * by a self-update too) as is. With `latest`, fresh chats end up on the channel's newest release
   * (snapshot VMs run `t3 update`, others install it), so that release, resolved once on the Hub
   * and cached; the VM never queries GitHub itself. Undefined when the lookup fails: the VM keeps
   * its version rather than being moved to a guess. Provisioning never downgrades a woken VM.
   */
  async wakeT3Version(): Promise<string | undefined> {
    const configured = this.config.t3.version;
    if (configured && configured !== "latest") return configured;
    const exact = await this.lifecycle.resolveLatestT3Version();
    return exact && exact !== "latest" ? exact : undefined;
  }

  /** Makes the descriptor (and so the `subscribeServerLifecycle` replay) report this version. */
  private applyServerVersion(targetVersion: string, channel: "stable" | "nightly"): void {
    this.config.t3.version = targetVersion;
    this.config.t3.channel = channel;
    const prevTpl = this.state.getTemplates().descriptor;
    if (prevTpl && prevTpl.serverVersion !== targetVersion) {
      this.state.setTemplates({ ...prevTpl, serverVersion: targetVersion }, null);
    }
  }

  private async handleProjectCloneStart(
    ws: ServerWebSocket<HubWsData>,
    reqId: string | number,
    payload: Record<string, unknown>,
  ): Promise<void> {
    try {
      const projectId = typeof payload.projectId === "string" && payload.projectId ? payload.projectId : randomUUID();
      const title = typeof payload.title === "string" ? payload.title.trim() : "";
      const remoteUrlInput = typeof payload.remoteUrl === "string" ? payload.remoteUrl.trim() : "";
      const repositoryInput = typeof payload.repository === "string" ? payload.repository.trim() : "";
      const destinationPath = typeof payload.destinationPath === "string" ? payload.destinationPath.trim() : "";
      const repoInput = remoteUrlInput || repositoryInput;
      if (!repoInput) {
        sendRpcExitFailure(ws, reqId, "projectClone.start requires remoteUrl or repository");
        return;
      }

      const { name, project } = buildAutoProjectConfig({
        repo: repoInput,
        name: title || undefined,
        workdir: destinationPath || undefined,
      });

      // The same clone sent again while it still bakes (a resent request): answer, don't bake twice
      const running = this.activeProjectClones.get(projectId);
      if (running?.phase === "running" && this.projectCloneRuns.get(projectId)?.projectKey === name) {
        sendRpcExitSuccess(ws, reqId, { projectId, cwd: running.destinationPath, remoteUrl: running.remoteUrl, repository: null });
        return;
      }

      const isNew = !this.state.getAllProjects(this.config)[name];
      this.state.addDynamicProject(name, project, projectId);
      if (isNew && !this.state.getBake(name)) this.projectsRegisteredByClone.add(projectId);
      this.notifyProjectAdded(name);
      this.startBackgroundProjectBake(projectId, name, project.repo ?? repoInput, project.workdir);

      console.log(`[hub] auto-registered repo "${name}" (${project.repo}) via T3 projectClone.start -> baking ${project.snapshot}`);
      sendRpcExitSuccess(ws, reqId, {
        projectId,
        cwd: project.workdir,
        remoteUrl: project.repo ?? repoInput,
        repository: null,
      });
    } catch (err) {
      sendRpcExitFailure(ws, reqId, err instanceof Error ? err.message : String(err));
    }
  }

  /**
   * `projectClone.cancel`: stops a clone's bake before its snapshot is saved (the temp VM is deleted right
   * away). Once saving has started the bake is left to finish and nothing is applied. A project this clone
   * registered, with no snapshot and nothing using it, is unregistered and its clone dropped from the list
   * (T3 then stops waiting on it); otherwise the clone stays as `cancelled`, ready for Retry.
   */
  private cancelProjectClone(projectId: string): boolean {
    const run = this.projectCloneRuns.get(projectId);
    const snapshot = this.activeProjectClones.get(projectId);
    if (!run || snapshot?.phase !== "running" || run.step === "save") return false;

    this.projectCloneRuns.delete(projectId);
    this.stopProjectCloneTicker(run);
    run.controller.abort();
    const key = run.projectKey;
    console.log(`[hub] clone of "${key}" cancelled at ${run.step ?? "start"}; stopping its bake`);

    const inUse =
      this.state.listHubSandboxes().some((sb) => sb.project === key) ||
      Array.from(this.pendingThreads.values()).some((p) => p.record.projectKey === key) ||
      Array.from(this.threadShells.values()).some((t) => t.projectId === projectId);
    const removedHubId =
      this.projectsRegisteredByClone.has(projectId) && !this.state.getBake(key) && !inUse
        ? this.state.removeDynamicProject(key)
        : null;
    if (removedHubId) {
      this.projectsRegisteredByClone.delete(projectId);
      this.activeProjectClones.delete(projectId);
      this.notifyProjectRemoved(removedHubId);
    } else {
      this.activeProjectClones.set(projectId, {
        ...snapshot,
        phase: "cancelled",
        error: null,
        endedAt: new Date().toISOString(),
        sequence: ++this.projectCloneSequence,
      });
    }
    this.broadcastProjectClones();
    return true;
  }

  private stopProjectCloneTicker(run: ProjectCloneRun): void {
    if (run.ticker) clearInterval(run.ticker);
    run.ticker = null;
  }

  private startBackgroundProjectBake(
    projectId: string,
    projectKey: string,
    remoteUrl: string,
    destinationPath: string,
  ): void {
    const previous = this.projectCloneRuns.get(projectId);
    if (previous) this.stopProjectCloneTicker(previous);
    const run: ProjectCloneRun = {
      projectKey,
      controller: new AbortController(),
      ticker: null,
      step: null,
      stepStartedAt: 0,
      stage: "connecting",
      percent: 0,
    };
    this.projectCloneRuns.set(projectId, run);
    const startedAt = new Date().toISOString();
    const write = (
      next: Pick<ProjectCloneSnapshotState, "phase" | "stage" | "percent" | "detail" | "error" | "endedAt">,
    ): boolean => {
      if (this.projectCloneRuns.get(projectId) !== run) return false;
      this.activeProjectClones.set(projectId, {
        projectId,
        remoteUrl,
        destinationPath,
        repository: null,
        ...next,
        startedAt,
        sequence: ++this.projectCloneSequence,
      });
      this.broadcastProjectClones();
      return true;
    };
    const showStep = () => {
      if (!run.step) return;
      const p = bakeProgress(run.step, Date.now() - run.stepStartedAt);
      run.stage = p.stage;
      run.percent = Math.max(run.percent, p.percent);
      write({ phase: "running", stage: p.stage, percent: run.percent, detail: p.detail, error: null, endedAt: null });
    };

    write({
      phase: "running",
      stage: "connecting",
      percent: 0,
      detail: `Preparing Boat snapshot env-${projectKey}`.slice(0, PROJECT_CLONE_DETAIL_MAX),
      error: null,
      endedAt: null,
    });
    run.ticker = setInterval(showStep, this.projectCloneTickMs);

    void this.lifecycle
      .bake(projectKey, {
        signal: run.controller.signal,
        onProgress: (step) => {
          run.step = step;
          run.stepStartedAt = Date.now();
          showStep();
        },
      })
      .then(
        (res) => {
          this.stopProjectCloneTicker(run);
          // Baked: the project now has a snapshot, so a later cancel never unregisters it
          if (this.projectCloneRuns.get(projectId) === run) this.projectsRegisteredByClone.delete(projectId);
          write({
            phase: "done",
            stage: "checkout",
            percent: 100,
            detail: `Snapshot ${res.snapshot} ready`.slice(0, PROJECT_CLONE_DETAIL_MAX),
            error: null,
            endedAt: new Date().toISOString(),
          });
          setTimeout(() => {
            if (this.projectCloneRuns.get(projectId) !== run) return;
            this.projectCloneRuns.delete(projectId);
            if (this.activeProjectClones.get(projectId)?.phase === "done") {
              this.activeProjectClones.delete(projectId);
              this.broadcastProjectClones();
            }
          }, 5_000);
        },
        (err) => {
          this.stopProjectCloneTicker(run);
          // A cancelled run was already replaced in `projectCloneRuns`: it must not bring the bar back as failed
          if (this.projectCloneRuns.get(projectId) !== run) return;
          const msg = err instanceof Error ? err.message : String(err);
          console.error(`[hub] background bake failed for "${projectKey}":`, msg);
          write({
            phase: "failed",
            stage: run.stage,
            percent: null,
            detail: null,
            error: msg.slice(0, 1000),
            endedAt: new Date().toISOString(),
          });
        },
      );
  }

  private findSandboxByCwd(cwd: string): HubSandboxRecord | undefined {
    // 1. Exact or prefix match on a thread's worktreePath (100% deterministic for parallel chats!)
    for (const [wt, sbId] of this.worktreeToSandbox) {
      if (cwd === wt || cwd.startsWith(`${wt}/`)) {
        const sb = this.state.getHubSandbox(sbId);
        if (sb && sb.phase === "running") return sb;
      }
    }
    // 2. Fallback to any running sandbox of the project matching this workdir
    const key = this.projectKeyFromWorkdir(cwd);
    return key ? this.anyRunningSandboxForProject(key) : undefined;
  }

  private anyRunningSandboxForProject(projectKey: string): HubSandboxRecord | undefined {
    return this.state
      .listHubSandboxes()
      .find(
        (s) =>
          s.project === projectKey &&
          s.phase === "running" &&
          !this.destroyingSandboxes.has(s.sandboxId) &&
          !this.inFlightSleeps.has(s.sandboxId),
      );
  }

  private anyRunningSandbox(): HubSandboxRecord | undefined {
    // Not one being destroyed or going to sleep (its bridge is already gone)
    return this.state
      .listHubSandboxes()
      .find((s) => s.phase === "running" && !this.destroyingSandboxes.has(s.sandboxId) && !this.inFlightSleeps.has(s.sandboxId));
  }

  /**
   * The VM a media socket or request goes to. A preview stream goes to its chat's VM only, never
   * another chat's; it joins a boot or wake under way (bounded) but never starts a wake itself: the
   * client reconnects every few seconds, and the preview RPCs (`preview.list`, `preview.open`)
   * already wake the chat. The device hub names no chat and goes to any running VM.
   */
  private async resolveMediaTarget(data: HubMediaWsData): Promise<MediaTarget> {
    if (data.threadId === null) {
      const sb = this.anyRunningSandbox();
      return sb ? { ok: true, sandbox: sb } : { ok: false, code: MEDIA_RETRY_CLOSE, reason: "No Boat VM is running" };
    }
    return this.mediaTargetForThread(data.threadId);
  }

  private async mediaTargetForThread(threadId: string): Promise<MediaTarget> {
    const gone: MediaTarget = { ok: false, code: MEDIA_GONE_CLOSE, reason: "This chat's Boat VM no longer exists" };
    if (!this.threadHasVm(threadId)) return gone;
    const boundId = this.threadToSandbox.get(threadId);
    const starting =
      this.pendingThreads.get(threadId)?.ready ??
      this.inFlightSpawns.get(threadId) ??
      (boundId ? this.inFlightWakes.get(boundId) : undefined);
    if (starting) {
      let timer: ReturnType<typeof setTimeout> | undefined;
      await Promise.race([
        starting.catch(() => undefined),
        new Promise((resolve) => (timer = setTimeout(resolve, this.mediaJoinTimeoutMs))),
      ]);
      clearTimeout(timer);
    }
    if (!this.threadHasVm(threadId)) return gone;
    const sandboxId = this.threadToSandbox.get(threadId);
    const sb = sandboxId ? this.state.getHubSandbox(sandboxId) : undefined;
    if (sb?.phase === "running" && !this.inFlightSleeps.has(sb.sandboxId)) return { ok: true, sandbox: sb };
    return {
      ok: false,
      code: MEDIA_RETRY_CLOSE,
      reason: sb?.phase === "sleeping" ? "The chat's VM is asleep" : "The chat's VM is still starting",
    };
  }

  /** Preview downloads and file-chooser uploads, and device-hub HTTP: to the same VM as the socket. */
  private async proxyMediaHttp(req: Request, url: URL): Promise<Response> {
    const threadId = mediaThreadId(url);
    const target = threadId
      ? await this.mediaTargetForThread(threadId)
      : await this.resolveMediaTarget({ threadId: null } as HubMediaWsData);
    if (!target.ok) {
      const status = target.code === MEDIA_GONE_CLOSE ? 404 : 503;
      return withCors(new Response(target.reason, { status }));
    }
    const sb = this.state.getHubSandbox(target.sandbox.sandboxId);
    if (!sb) return withCors(new Response("Not Found", { status: 404 }));
    return this.proxyHttpToSandbox(sb, req, withoutHubTicket(url), false);
  }

  /** Opens a merged local-server discovery stream (desktop-proxy mode) backed by one upstream subscription per VM. */
  private openDiscoveredServersStream(ws: ServerWebSocket<HubWsData>, reqId: string | number, payload: unknown): void {
    const key = String(reqId);
    this.closeDiscoveredServersStream(ws, key);
    let streams = this.discoveredServersSubs.get(ws);
    if (!streams) this.discoveredServersSubs.set(ws, (streams = new Map()));
    const stream: DiscoveredServersStream = { rawId: reqId, payload: payload ?? {}, upstream: new Map() };
    streams.set(key, stream);
    ws.data.localStreams.set(key, { rawId: reqId, tag: "subscribeDiscoveredLocalServers", payload });
    for (const [sandboxId, bridge] of this.bridges) {
      if (bridge.isOpen()) this.ensureDiscoveredServersUpstream(sandboxId, bridge);
    }
    this.pushDiscoveredServersSnapshot(ws, stream);
  }

  private ensureDiscoveredServersUpstream(sandboxId: string, bridge: HubVmBridge): void {
    if (!this.portGateway || this.discoveredServersSubs.size === 0) return;
    if (this.discoveredServersUpstream.has(sandboxId) || !bridge.isOpen()) return;
    let upReqId = "";
    upReqId = bridge.openStream(
      "subscribeDiscoveredLocalServers",
      {},
      (values) => this.handleDiscoveredServersChunk(sandboxId, values),
      () => {
        if (this.discoveredServersUpstream.get(sandboxId) === upReqId) {
          this.discoveredServersUpstream.delete(sandboxId);
          if (this.discoveredServersBySandbox.delete(sandboxId)) this.broadcastDiscoveredServersSnapshot();
        }
      },
    );
    this.discoveredServersUpstream.set(sandboxId, upReqId);
  }

  private adoptDiscoveredServersStreams(sandboxId: string): void {
    if (!this.portGateway || this.discoveredServersSubs.size === 0) return;
    const bridge = this.bridges.get(sandboxId);
    if (!bridge?.isOpen()) return;
    this.ensureDiscoveredServersUpstream(sandboxId, bridge);
  }

  private closeDiscoveredServersStream(ws: ServerWebSocket<HubWsData>, key: string): void {
    const streams = this.discoveredServersSubs.get(ws);
    const stream = streams?.get(key);
    if (!streams || !stream) return;
    streams.delete(key);
    if (streams.size === 0) this.discoveredServersSubs.delete(ws);
    if (this.discoveredServersSubs.size === 0) {
      for (const [sandboxId, upReqId] of Array.from(this.discoveredServersUpstream)) {
        this.discoveredServersUpstream.delete(sandboxId);
        this.bridges.get(sandboxId)?.sendInterrupt(upReqId);
      }
      this.discoveredServersBySandbox.clear();
    }
  }

  private handleDiscoveredServersChunk(sandboxId: string, values: unknown[]): void {
    let latest: { servers: Record<string, unknown>[]; configuredUrlProbing?: true } | null = null;
    for (const raw of values) {
      if (!raw || typeof raw !== "object") continue;
      const obj = raw as { servers?: unknown; configuredUrlProbing?: unknown };
      if (Array.isArray(obj.servers)) {
        latest = {
          servers: obj.servers.filter((server): server is Record<string, unknown> => !!server && typeof server === "object"),
          ...(obj.configuredUrlProbing === true ? { configuredUrlProbing: true as const } : {}),
        };
      }
    }
    if (!latest) return;
    this.discoveredServersBySandbox.set(sandboxId, latest);
    this.broadcastDiscoveredServersSnapshot();
  }

  private rewriteDiscoveredServer(sandboxId: string, server: Record<string, unknown>): Record<string, unknown> {
    if (!this.portGateway || typeof server.url !== "string") return server;
    const parsed = parseLoopbackPreviewUrl(server.url);
    if (!parsed) return server;
    return { ...server, url: this.portGateway.buildPreviewUrl(sandboxId, parsed.port, parsed.pathAndQuery) };
  }

  private mergedDiscoveredServersSnapshot(): Record<string, unknown> {
    const servers: Record<string, unknown>[] = [];
    let configuredUrlProbing = false;
    for (const [sandboxId, discovered] of this.discoveredServersBySandbox) {
      if (discovered.configuredUrlProbing) configuredUrlProbing = true;
      for (const server of discovered.servers) servers.push(this.rewriteDiscoveredServer(sandboxId, server));
    }
    return {
      servers,
      scannedAt: new Date().toISOString(),
      ...(configuredUrlProbing ? { configuredUrlProbing: true } : {}),
    };
  }

  private pushDiscoveredServersSnapshot(ws: ServerWebSocket<HubWsData>, stream: DiscoveredServersStream): void {
    if (!this.clients.has(ws)) return;
    sendRpcFrame(ws, { _tag: "Chunk", requestId: stream.rawId, values: [this.mergedDiscoveredServersSnapshot()] });
  }

  private broadcastDiscoveredServersSnapshot(): void {
    for (const [ws, streams] of this.discoveredServersSubs) {
      for (const stream of streams.values()) this.pushDiscoveredServersSnapshot(ws, stream);
    }
  }

  private rememberTunnelSandbox(clientId: string, port: number, sandboxId: string): void {
    const key = `${clientId}:${port}`;
    const prev = this.lastTunnelSandboxByClientPort.get(key);
    this.lastTunnelSandboxByClientPort.set(key, sandboxId);
    if (prev !== sandboxId) {
      console.log(`[hub-tunnel] port=${port} routed to ${sandboxId}`);
    }
  }

  /** Ordered running VMs that could own `port` for `/api/preview/tunnel`. */
  private resolveTunnelCandidates(clientId: string, port: number): HubSandboxRecord[] {
    const running = this.state
      .listHubSandboxes()
      .filter(
        (sb) =>
          sb.phase === "running" &&
          Boolean(sb.upstreamUrl) &&
          !this.destroyingSandboxes.has(sb.sandboxId) &&
          !this.inFlightSleeps.has(sb.sandboxId),
      )
      .sort((a, b) => (b.lastActiveAt ?? "").localeCompare(a.lastActiveAt ?? ""));
    if (running.length <= 1) return running;

    const byId = new Map(running.map((sb) => [sb.sandboxId, sb]));
    const cachedId = this.lastTunnelSandboxByClientPort.get(`${clientId}:${port}`);
    const activeId = this.lastActiveSandboxByClient.get(clientId);
    const ordered: HubSandboxRecord[] = [];
    const seen = new Set<string>();
    const add = (sb: HubSandboxRecord | undefined) => {
      if (!sb || seen.has(sb.sandboxId)) return;
      seen.add(sb.sandboxId);
      ordered.push(sb);
    };

    const hasPort = (sandboxId: string) =>
      this.discoveredServersBySandbox.get(sandboxId)?.servers.some((s) => s.port === port) ?? false;
    const knownWithoutPort = (sandboxId: string) =>
      this.discoveredServersBySandbox.has(sandboxId) && !hasPort(sandboxId);

    if (activeId && !knownWithoutPort(activeId)) add(byId.get(activeId));
    if (cachedId) add(byId.get(cachedId));
    for (const sb of running) {
      if (hasPort(sb.sandboxId)) add(sb);
    }
    if (activeId) add(byId.get(activeId));
    for (const sb of running) add(sb);
    return ordered;
  }

  private shouldProjectAgentTabs(): boolean {
    return Boolean(this.portGateway) && this.config.hub?.preview?.projectAgentTabs !== false;
  }

  private projectPreviewSnapshot(sandboxId: string, raw: unknown): Record<string, unknown> | null {
    if (!this.shouldProjectAgentTabs() || !raw || typeof raw !== "object") return null;
    const snap = raw as Record<string, unknown>;
    if (snap.runtime !== "server") return null;
    const tabId = typeof snap.tabId === "string" ? snap.tabId : null;
    const navStatus =
      snap.navStatus && typeof snap.navStatus === "object" ? (snap.navStatus as Record<string, unknown>) : null;
    const sourceUrl = navStatus && typeof navStatus.url === "string" ? navStatus.url : null;
    let nextNavStatus = navStatus;
    if (navStatus && sourceUrl && this.portGateway) {
      const parsed = parseLoopbackPreviewUrl(sourceUrl);
      if (parsed) {
        nextNavStatus = {
          ...navStatus,
          url: this.portGateway.buildPreviewUrl(sandboxId, parsed.port, parsed.pathAndQuery),
        };
      }
    }
    if (tabId) {
      this.projectedDesktopTabs.set(tabId, { sandboxId, lastSourceUrl: sourceUrl });
    }
    const { headless: _headless, automationOwner: _owner, ...rest } = snap;
    return {
      ...rest,
      runtime: "desktop",
      ...(nextNavStatus ? { navStatus: nextNavStatus } : {}),
    };
  }

  private projectPreviewListResult(sandboxId: string, raw: unknown): unknown {
    if (!this.shouldProjectAgentTabs() || !raw || typeof raw !== "object") return raw;
    const obj = raw as Record<string, unknown>;
    if (!Array.isArray(obj.sessions)) return raw;
    const sessions = obj.sessions.map((session) => this.projectPreviewSnapshot(sandboxId, session) ?? session);
    return { ...obj, sessions };
  }

  private projectPreviewEvents(sandboxId: string, values: unknown[]): unknown[] {
    if (!this.shouldProjectAgentTabs()) return values;
    const out: unknown[] = [];
    for (const raw of values) {
      if (!raw || typeof raw !== "object") {
        out.push(raw);
        continue;
      }
      const ev = raw as Record<string, unknown>;
      const type = ev.type;
      const tabId = typeof ev.tabId === "string" ? ev.tabId : "";

      if (type === "closed") {
        if (tabId) this.projectedDesktopTabs.delete(tabId);
        out.push(ev);
        continue;
      }

      const snap = ev.snapshot && typeof ev.snapshot === "object" ? (ev.snapshot as Record<string, unknown>) : null;
      if (snap && snap.runtime === "server") {
        if (type === "opened") {
          const projected = this.projectPreviewSnapshot(sandboxId, snap);
          out.push(projected ? { ...ev, snapshot: projected } : ev);
          continue;
        }
        if (type === "navigated") {
          const prev = tabId ? this.projectedDesktopTabs.get(tabId) : undefined;
          const navStatus =
            snap.navStatus && typeof snap.navStatus === "object" ? (snap.navStatus as Record<string, unknown>) : null;
          const sourceUrl = navStatus && typeof navStatus.url === "string" ? navStatus.url : null;
          if (prev && sourceUrl === prev.lastSourceUrl) {
            // Suppress Loading -> Loaded echo for the same URL so Electron does not reload the user's tab
            continue;
          }
          const projected = this.projectPreviewSnapshot(sandboxId, snap);
          out.push(projected ? { ...ev, snapshot: projected } : ev);
          continue;
        }
        if (type === "resized") {
          if (tabId && this.projectedDesktopTabs.has(tabId)) continue;
        }
      }

      if (type === "failed" && tabId && this.projectedDesktopTabs.has(tabId)) {
        continue;
      }

      out.push(ev);
    }
    return out;
  }

  /** Drops every lazy preview endpoint, native preview tunnel, and discovered server of a VM that is asleep, gone, or being destroyed. */
  private invalidateSandboxNetworking(sandboxId: string): void {
    this.tunnel.closeSandbox(sandboxId, 1001, "Sandbox stopped");
    this.portGateway?.invalidateSandbox(sandboxId);
    for (const [cid, mapped] of Array.from(this.lastActiveSandboxByClient)) {
      if (mapped === sandboxId) this.lastActiveSandboxByClient.delete(cid);
    }
    for (const [key, mapped] of Array.from(this.lastTunnelSandboxByClientPort)) {
      if (mapped === sandboxId) this.lastTunnelSandboxByClientPort.delete(key);
    }
    for (const [tabId, entry] of Array.from(this.projectedDesktopTabs)) {
      if (entry.sandboxId === sandboxId) this.projectedDesktopTabs.delete(tabId);
    }
    const upReqId = this.discoveredServersUpstream.get(sandboxId);
    if (upReqId) {
      this.discoveredServersUpstream.delete(sandboxId);
      this.bridges.get(sandboxId)?.sendInterrupt(upReqId);
    }
    if (this.discoveredServersBySandbox.delete(sandboxId)) this.broadcastDiscoveredServersSnapshot();
  }

  /** Opens a merged event stream for a client on every open VM bridge (more join as they open). */
  private openFanoutStream(ws: ServerWebSocket<HubWsData>, reqId: string | number, tag: string, payload: unknown): void {
    const key = String(reqId);
    this.closeFanoutStream(ws, key);
    let streams = this.fanoutStreams.get(ws);
    if (!streams) this.fanoutStreams.set(ws, (streams = new Map()));
    streams.set(key, { rawId: reqId, tag, payload: payload ?? {}, upstream: new Map() });
    for (const [sandboxId, bridge] of this.bridges) {
      if (bridge.isOpen()) this.attachFanoutStream(ws, key, sandboxId, bridge);
    }
  }

  private attachFanoutStream(ws: ServerWebSocket<HubWsData>, key: string, sandboxId: string, bridge: HubVmBridge): void {
    const stream = this.fanoutStreams.get(ws)?.get(key);
    if (!stream || stream.upstream.has(sandboxId) || !this.clients.has(ws)) return;
    let upReqId = "";
    upReqId = bridge.openStream(
      stream.tag,
      stream.payload,
      (values) => {
        const out = stream.tag === "subscribePreviewEvents" ? this.projectPreviewEvents(sandboxId, values) : values;
        if (out.length > 0) sendRpcFrame(ws, { _tag: "Chunk", requestId: stream.rawId, values: out });
      },
      // The VM ended it or went away: forget it quietly; the bridge's next open subscribes again
      () => {
        if (stream.upstream.get(sandboxId) === upReqId) stream.upstream.delete(sandboxId);
      },
    );
    stream.upstream.set(sandboxId, upReqId);
  }

  private adoptFanoutStreams(sandboxId: string): void {
    const bridge = this.bridges.get(sandboxId);
    if (!bridge?.isOpen()) return;
    for (const [ws, streams] of this.fanoutStreams) {
      for (const key of streams.keys()) this.attachFanoutStream(ws, key, sandboxId, bridge);
    }
  }

  private closeFanoutStream(ws: ServerWebSocket<HubWsData>, key: string): void {
    const streams = this.fanoutStreams.get(ws);
    const stream = streams?.get(key);
    if (!streams || !stream) return;
    streams.delete(key);
    for (const [sandboxId, upReqId] of stream.upstream) this.bridges.get(sandboxId)?.sendInterrupt(upReqId);
  }

  private async proxyHttpToSandbox(
    sb: HubSandboxRecord,
    req: Request,
    url: URL,
    isUrlTokenRoute: boolean,
  ): Promise<Response> {
    const upstreamUrl = `${sb.upstreamUrl}${url.pathname}${url.search}`;
    const headers = new Headers();
    for (const [k, v] of req.headers) {
      const lower = k.toLowerCase();
      if (HOP_BY_HOP.has(lower) || lower === "authorization") continue;
      headers.set(k, v);
    }
    if (sb.upstreamHeaders) {
      for (const [hk, hv] of Object.entries(sb.upstreamHeaders)) {
        headers.set(hk, hv);
      }
    }
    if (!isUrlTokenRoute) {
      headers.set("authorization", `Bearer ${sb.upstreamToken}`);
    }
    try {
      const res = await fetch(upstreamUrl, {
        method: req.method,
        headers,
        body: req.method === "GET" || req.method === "HEAD" ? undefined : req.body,
        redirect: "manual",
        signal: AbortSignal.timeout(60_000),
      });
      const outHeaders = new Headers();
      for (const [k, v] of res.headers) {
        if (!STRIP_RESPONSE_HEADERS.has(k.toLowerCase())) outHeaders.set(k, v);
      }
      return withCors(new Response(res.body, { status: res.status, headers: outHeaders }));
    } catch (err) {
      console.error(`[hub] HTTP proxy error to ${sb.sandboxId}:`, err);
      return withCors(Response.json({ error: "bad_gateway" }, { status: 502 }));
    }
  }
}

export function decodeRpcFrames<T>(raw: string): T[] {
  try {
    const parsed = JSON.parse(raw) as unknown;
    return (Array.isArray(parsed) ? parsed : [parsed]) as T[];
  } catch {
    return [];
  }
}

/**
 * Target UTF-8 byte budget per chunk when a T3 client connects with `?frameParts=1`.
 * Smaller than T3's 48 KiB default so each chunk arrives well within the client's 15 s
 * liveness window even on degraded/high-latency links (each `\u001e`-prefixed part emits a
 * client-side Pong tick in T3's `joinSocketFrameParts`).
 */
export const SOCKET_FRAME_PART_BYTES = 16_384;
// Matches T3 Code's `packages/shared/src/socketFrameParts.ts`: ASCII Record Separator (0x1E),
// which RFC 8259 forbids unescaped in JSON.
export const SOCKET_FRAME_PART_PREFIX = "\u001e";
/** Minimum JSON frame size (chars) before enabling permessage-deflate on a WebSocket frame. */
const RPC_COMPRESS_MIN_CHARS = 1024;

/**
 * Splits a large outgoing RPC JSON frame into T3 `frameParts=1` chunks on UTF-8 byte
 * boundaries without ever splitting a UTF-16 surrogate pair. If a non-JSON final segment
 * itself begins with `\u001e`, it is emitted as a continuation part followed by an empty
 * terminator frame so `joinSocketFrameParts` never mistakes it for another continuation part.
 */
export function splitSocketFrame(frame: string, partBytes = SOCKET_FRAME_PART_BYTES): string[] {
  if (partBytes < 5 || frame.length * 3 <= partBytes) return [frame];
  const parts: string[] = [];
  let start = 0;
  let bytes = 1; // reserve 1 byte for the leading `.` prefix
  for (let i = 0; i < frame.length; ) {
    const code = frame.charCodeAt(i);
    const pair = code >= 0xd800 && code <= 0xdbff && i + 1 < frame.length;
    const size = pair ? 4 : code < 0x80 ? 1 : code < 0x800 ? 2 : 3;
    if (bytes + size > partBytes && i > start) {
      parts.push(SOCKET_FRAME_PART_PREFIX + frame.slice(start, i));
      start = i;
      bytes = 1;
    }
    bytes += size;
    i += pair ? 2 : 1;
  }
  const tail = frame.slice(start);
  if (parts.length > 0 && tail.startsWith(SOCKET_FRAME_PART_PREFIX)) {
    parts.push(SOCKET_FRAME_PART_PREFIX + tail, "");
  } else {
    parts.push(tail);
  }
  return parts;
}

function sendRpcFrame(ws: ServerWebSocket<HubWsData>, frame: Record<string, unknown>): void {
  try {
    const encoded = JSON.stringify(frame);
    if (ws.data?.frameParts) {
      for (const part of splitSocketFrame(encoded)) {
        ws.sendText(part, part.length >= RPC_COMPRESS_MIN_CHARS);
      }
      return;
    }
    ws.sendText(encoded, encoded.length >= RPC_COMPRESS_MIN_CHARS);
  } catch {
    // client already closed
  }
}

function sendRpcExitSuccess(ws: ServerWebSocket<HubWsData>, requestId: string | number, value: unknown): void {
  sendRpcFrame(ws, {
    _tag: "Exit",
    requestId,
    // JSON drops an undefined key, and the client's Exit codec requires `value` (null for void and stream exits)
    exit: { _tag: "Success", value: value === undefined ? null : value },
  });
}

/**
 * One reason of an Effect 4 `Cause` as `RpcServer` encodes it: T3 Code 0.1.12+ sends a failure's
 * cause as an array of these. A `Fail` error is decoded with the RPC's own error schema, so a
 * Hub-only error type is rejected; a `Die` defect accepts any string.
 */
export type RpcCauseReason =
  | { _tag: "Fail"; error: Record<string, unknown> }
  | { _tag: "Die"; defect: unknown }
  | { _tag: "Interrupt"; fiberId: number | null };

/** Cause for a failure whose error is in no RPC's error union, as a real T3 server sends for an unknown tag. */
export function hubDefectCause(message: string): RpcCauseReason[] {
  return [{ _tag: "Die", defect: message }];
}

/** True for the Hub's own "could not reach the VM" failures, as opposed to an error the VM sent. */
function isHubTransportFailure(cause: unknown): boolean {
  const reasons = Array.isArray(cause) ? (cause as RpcCauseReason[]) : [];
  return reasons.some(
    (r) =>
      r._tag === "Die" &&
      typeof r.defect === "string" &&
      (["VM not connected", "Upstream VM disconnected", "Sandbox stopped"].includes(r.defect) || r.defect.endsWith(" timed out")),
  );
}

/** Ends a request with an untyped failure (`Die`): the client decodes it for every RPC. */
function sendRpcExitFailure(ws: ServerWebSocket<HubWsData>, requestId: string | number, message: string): void {
  sendRpcFrame(ws, {
    _tag: "Exit",
    requestId,
    exit: { _tag: "Failure", cause: hubDefectCause(message) },
  });
}

/** Ends a request with a typed failure; `error._tag` must be in that RPC's error union. */
function sendRpcExitFail(ws: ServerWebSocket<HubWsData>, requestId: string | number, error: Record<string, unknown>): void {
  sendRpcFrame(ws, {
    _tag: "Exit",
    requestId,
    exit: { _tag: "Failure", cause: [{ _tag: "Fail", error }] satisfies RpcCauseReason[] },
  });
}

const PROVIDER_SLUG_PATTERN = /^[a-zA-Z][a-zA-Z0-9_-]{0,63}$/;

/** The `instanceId` of a provider setup payload, if it is a valid provider slug. */
function providerInstanceIdOf(payload: unknown): string | null {
  const id = (payload as { instanceId?: unknown } | null)?.instanceId;
  return typeof id === "string" && PROVIDER_SLUG_PATTERN.test(id) ? id : null;
}

/**
 * The state a T3 server reports for a provider with no setup in progress: `ProviderAuthState` for
 * `provider.auth.subscribe`, `ProviderInstallState` for `provider.install.subscribe`. Fields
 * only a VM knows (runtime version, sign-in methods) are left unknown.
 */
export function idleProviderSetupState(tag: string, instanceId: string, providers: unknown): Record<string, unknown> {
  if (tag === "provider.auth.subscribe") {
    return {
      instanceId,
      phase: "idle",
      flowId: null,
      authorizationUrl: null,
      expiresAt: null,
      message: null,
      interaction: null,
    };
  }
  const cached = Array.isArray(providers)
    ? (providers as Array<{ instanceId?: unknown; driver?: unknown } | null>).find((p) => p?.instanceId === instanceId)
    : undefined;
  const driver = typeof cached?.driver === "string" && PROVIDER_SLUG_PATTERN.test(cached.driver) ? cached.driver : instanceId;
  return {
    driver,
    operationId: null,
    phase: "idle",
    downloadedBytes: 0,
    totalBytes: null,
    version: null,
    installedVersion: null,
    canRemove: false,
    message: null,
  };
}

function extractThreadId(payload: unknown): string | null {
  if (!payload || typeof payload !== "object") return null;
  const obj = payload as Record<string, unknown>;
  for (const key of ["threadId", "targetThreadId", "sourceThreadId", "parentThreadId"]) {
    if (typeof obj[key] === "string" && obj[key]) return obj[key] as string;
  }
  // `assets.createUrl` nests it: `{ resource: { _tag: "media-file", threadId, path } }`
  const resource = obj.resource as Record<string, unknown> | null | undefined;
  if (resource && typeof resource === "object" && typeof resource.threadId === "string" && resource.threadId) {
    return resource.threadId;
  }
  return null;
}

/** RPCs whose `threadId` is not a chat: a pull request review thread, or a thread in a linked environment. */
const NON_CHAT_THREAD_ID_PREFIXES = ["pullRequests."];
const NON_CHAT_THREAD_ID_METHODS = new Set(["peerLinks.subscribeThread", "peerLinks.threadItem", "peerLinks.threadHistoryPage"]);

/** The chat a request belongs to, for RPCs without an explicit route; null for one that names no chat. */
export function chatThreadIdOf(tag: string, payload: unknown): string | null {
  // A linked environment's thread is a real ThreadId, just not one of ours: the contract can't tell
  if (NON_CHAT_THREAD_ID_METHODS.has(tag)) return null;
  // T3's contracts say which fields are chat IDs (a PR review `threadId` is not one)
  const fromContract = contractChatThreadId(tag, payload);
  if (fromContract !== undefined) return fromContract;
  // A tag newer than the bundled contracts: fall back to field names
  if (NON_CHAT_THREAD_ID_PREFIXES.some((p) => tag.startsWith(p))) return null;
  return extractThreadId(payload);
}

/** True when a command the Hub recorded while the VM slept archived this chat (not yet delivered). */
function archivedWhileAsleep(sb: HubSandboxRecord, threadId: string): boolean {
  return (sb.queuedCommands ?? []).some((c) => c.threadId === threadId && c.payload.type === "thread.archive");
}

/** A sidebar row still in the active list: not archived, not deleted, not a subagent. */
function isOpenTopLevelRow(row: Record<string, unknown> | undefined): boolean {
  if (!row) return false;
  if ((row.lineage as { relationshipToParent?: unknown } | undefined)?.relationshipToParent === "subagent") return false;
  return row.archivedAt == null && row.deletedAt == null;
}

const THREAD_VM_GONE_DETAIL =
  "This chat's Boat VM no longer exists. Chats on Boat are disposable: their files and pending requests went with the VM.";

/**
 * The typed error (in that RPC's own error union, per T3 Code 0.1.13 contracts) for a chat-scoped
 * request whose VM is gone, or null when the union has no fitting member (the caller sends `Die`).
 */
export function threadGoneError(
  tag: string,
  payload: unknown,
  detail: string = THREAD_VM_GONE_DETAIL,
): Record<string, unknown> | null {
  const p = (payload && typeof payload === "object" ? payload : {}) as Record<string, unknown>;
  switch (tag) {
    case "assets.createUrl":
      // Echoes the client's own resource, so it decodes as `AssetResource`
      return p.resource && typeof p.resource === "object"
        ? { _tag: "AssetWorkspaceContextNotFoundError", resource: p.resource }
        : null;
    case "secrets.answerRequest":
      return { _tag: "SecretRequestError", reason: "not_found" };
    case "agentFeedback.answerRequest":
      return { _tag: "AgentFeedbackRequestError", reason: "not_found" };
    case "peerLinks.answerRequest":
      return { _tag: "PeerLinkRequestError", reason: "not_found" };
    case "guestShare.create":
      return { _tag: "GuestShareCreateError", reason: "thread_unavailable" };
    case "provider.mcpSignIn.start":
    case "provider.mcpSignIn.complete":
      return typeof p.server === "string" ? { _tag: "ProviderMcpSignInError", server: p.server, detail } : null;
    case "provider.uploadFeedback":
      return typeof p.threadId === "string" ? { _tag: "ProviderUploadFeedbackError", threadId: p.threadId } : null;
    case "workspace.addTaskFolderRepository":
      return { _tag: "TaskFolderError", operation: "add-repository", detail };
    case "scheduledTasks.upsert":
      return { _tag: "ScheduledTaskError", message: detail };
    case "assets.persistChatAttachments":
      return { _tag: "PersistChatAttachmentsError", message: detail };
  }
  if (tag.startsWith("mcpApps.") && typeof p.threadId === "string") {
    return { _tag: "McpAppRequestError", threadId: p.threadId, reason: "session-stopped" };
  }
  return null;
}

/** Drops `afterSequence: 0`, the Hub placeholder's cursor, so a VM answers with a full snapshot. */
function withoutZeroCursor(payload: unknown): unknown {
  if (!payload || typeof payload !== "object") return payload;
  const { afterSequence, ...rest } = payload as Record<string, unknown>;
  return afterSequence === 0 ? rest : payload;
}

export function rewriteProjectIds(val: unknown, fromId: string, toId: string): unknown {
  if (!fromId || !toId || fromId === toId || val === null || val === undefined) return val;
  if (typeof val === "string") return val === fromId ? toId : val;
  if (Array.isArray(val)) return val.map((item) => rewriteProjectIds(item, fromId, toId));
  if (typeof val === "object") {
    const out: Record<string, unknown> = {};
    for (const [k, v] of Object.entries(val as Record<string, unknown>)) {
      out[k] = rewriteProjectIds(v, fromId, toId);
    }
    return out;
  }
  return val;
}

function withCors(res: Response): Response {
  const headers = new Headers(res.headers);
  headers.set("access-control-allow-origin", "*");
  headers.set("access-control-allow-methods", "GET, POST, PUT, PATCH, DELETE, OPTIONS");
  headers.set(
    "access-control-allow-headers",
    "authorization, b3, traceparent, content-type, dpop, x-t3-orchestration-protocol, t3-mode-limit, t3-sender-thread",
  );
  if (!headers.has("access-control-expose-headers")) {
    headers.set("access-control-expose-headers", "t3-link-expires-at");
  }
  headers.set("access-control-max-age", "600");
  return applySecurityHeaders(new Response(res.body, { status: res.status, statusText: res.statusText, headers }));
}
