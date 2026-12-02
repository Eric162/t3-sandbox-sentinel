import { randomBytes } from "node:crypto";
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { AgentConfigSync } from "./agent-config-sync.ts";
import {
  CELESTO_MISSING_KEY_MESSAGE,
  DAYTONA_MISSING_KEY_MESSAGE,
  asSandboxProvider,
  createSandboxProvider,
  type LegacyBoatClient,
  type SandboxProvider,
} from "./providers/index.ts";
import { createBoatOAuthManagerFromConfig, type BoatOAuthManager } from "./boat-oauth.ts";
import { loadConfig, type SentinelConfig } from "./config.ts";
import { ControlPlane } from "./control.ts";
import { DashboardAuth } from "./dashboard-auth.ts";
import { HubServer, type HubMediaWsData, type HubSocketData, type HubTunnelWsData, type HubWsData } from "./hub.ts";
import type { PortGatewayWsData } from "./hub-port-gateway.ts";
import { JobManager } from "./jobs.ts";
import { KlavCliProvider, type KlavClient } from "./klav.ts";
import { LifecycleManager } from "./lifecycle.ts";
import { LlmProxy } from "./llm-proxy.ts";
import { runStdioMcp } from "./mcp.ts";
import { UpstreamMcpProxy } from "./mcp-proxy.ts";
import { SlotProxy, type WsData } from "./proxy.ts";
import { AuthRateLimiter, applySecurityHeaders } from "./security.ts";
import { SelfUpdater } from "./self-update.ts";
import { StateStore } from "./state.ts";

export type ServerWsData = WsData | HubSocketData | PortGatewayWsData;

export interface SentinelServerHandle {
  server: Bun.Server<ServerWsData>;
  state: StateStore;
  lifecycle: LifecycleManager;
  proxy: SlotProxy;
  hub?: HubServer;
  control: ControlPlane;
  jobs: JobManager;
  boatOAuth?: BoatOAuthManager;
  dashboardAuth?: DashboardAuth;
  selfUpdater?: SelfUpdater;
  agentConfigSync?: AgentConfigSync;
  stop: () => void;
}

export function hubT3VersionWarning(config: SentinelConfig): string | null {
  if (!config.hub || config.t3.version !== "latest") return null;
  return (
    "[sentinel] warning: t3.version is \"latest\". Pin an exact T3 version in sentinel.yaml " +
    "matching your Desktop/Mobile clients; \"latest\" can change under existing Hub chats and makes bakes harder to reproduce."
  );
}

export function createSentinelServer(
  config: SentinelConfig,
  providerOrLegacy?: SandboxProvider | LegacyBoatClient,
  opts: {
    startBackgroundLoops?: boolean;
    klav?: KlavClient;
    boatOAuth?: BoatOAuthManager;
    dashboardAuth?: DashboardAuth;
    selfUpdater?: SelfUpdater;
    agentConfigSync?: AgentConfigSync;
  } = {},
): SentinelServerHandle {
  const boatOAuth = opts.boatOAuth ?? createBoatOAuthManagerFromConfig(config);
  const dashboardAuth =
    opts.dashboardAuth ??
    (config.security?.dashboardAuth?.enabled !== false ? new DashboardAuth(config, { boatOAuth }) : undefined);
  const provider = providerOrLegacy
    ? asSandboxProvider(providerOrLegacy)
    : createSandboxProvider(config, { boatOAuth });
  const state = new StateStore(config.stateDir, config);
  const klav = opts.klav ?? (config.klav ? new KlavCliProvider(config.klav) : undefined);
  const rateLimiter = config.security?.disableRateLimit ? undefined : new AuthRateLimiter();
  const lifecycle = new LifecycleManager(config, state, provider, klav);
  const proxy = new SlotProxy(config, state, lifecycle, rateLimiter);
  const hub = config.hub ? new HubServer(config, state, provider, lifecycle, klav, rateLimiter) : undefined;
  const jobs = new JobManager();
  let stopFn: () => void = () => {};
  const selfUpdater =
    opts.selfUpdater ??
    new SelfUpdater(config.selfUpdate, {
      isBusy: () => lifecycle.hasActiveWork() ?? hub?.hasInFlightActivity() ?? null,
      onRestart: () => {
        stopFn();
        process.exit(0);
      },
    });
  const agentConfigSync =
    opts.agentConfigSync ??
    new AgentConfigSync(config.agentConfig, { syncDirs: config.boat.syncDirs ?? [] });
  const control = new ControlPlane(
    config,
    state,
    lifecycle,
    proxy,
    jobs,
    hub,
    rateLimiter,
    boatOAuth,
    dashboardAuth,
    selfUpdater,
    agentConfigSync,
  );
  const llmProxy = config.llmProxy ? new LlmProxy(config.llmProxy, state, rateLimiter) : null;
  const mcpProxy = config.mcpProxy ? new UpstreamMcpProxy(config.mcpProxy, state, rateLimiter) : null;

  if (opts.startBackgroundLoops !== false) {
    lifecycle.startBackgroundLoops();
    hub?.startBackgroundLoops();
    selfUpdater.start();
    agentConfigSync.start();
  }

  const slotWs = proxy.wsHandlers();
  const portGatewayWs = hub?.portGateway?.wsHandlers();
  const server = Bun.serve<ServerWsData>({
    hostname: config.listenHost,
    port: config.listenPort,
    // Bun defaults idleTimeout to 10s, which resets long proxy/control requests. Max is 255s.
    idleTimeout: 255,
    fetch(req, srv) {
      const host = (req.headers.get("host") ?? "").split(":")[0].toLowerCase();
      if (llmProxy && config.llmProxy && host === config.llmProxy.host) {
        return llmProxy.handle(req);
      }
      if (mcpProxy && config.mcpProxy && host === config.mcpProxy.host) {
        return mcpProxy.handle(req);
      }
      if (hub && config.hub && host === config.hub.host) {
        return hub.handleHttp(req, srv as unknown as Bun.Server<HubSocketData>);
      }
      if (hub?.portGateway?.resolveHost(req.headers.get("host"))) {
        return hub.portGateway.handleHttp(req, srv as unknown as Bun.Server<PortGatewayWsData>);
      }
      if (host === config.controlHost.toLowerCase() || host === "localhost" || host === "127.0.0.1") {
        return control.handle(req);
      }
      const slotName = proxy.resolveSlotFromHost(req.headers.get("host"));
      if (slotName) {
        return proxy.handleHttp(slotName, req, srv as unknown as Bun.Server<WsData>);
      }
      return applySecurityHeaders(new Response("Not found", { status: 404 }));
    },
    websocket: {
      // Compress large Hub RPC JSON frames when clients negotiate permessage-deflate.
      // Bun only compresses frames where `sendText(..., true)` is passed, so binary media
      // frames (JPEG/H.264) are never re-compressed.
      perMessageDeflate: true,
      sendPings: true,
      idleTimeout: 120,
      open(ws) {
        if (hub && "kind" in ws.data && ws.data.kind === "hub") {
          hub.onWsOpen(ws as Bun.ServerWebSocket<HubWsData>);
        } else if (hub && "kind" in ws.data && ws.data.kind === "hub-media") {
          hub.onMediaOpen(ws as Bun.ServerWebSocket<HubMediaWsData>);
        } else if (hub && "kind" in ws.data && ws.data.kind === "hub-tunnel") {
          hub.onTunnelOpen(ws as Bun.ServerWebSocket<HubTunnelWsData>);
        } else if (portGatewayWs && "kind" in ws.data && ws.data.kind === "port-gateway") {
          portGatewayWs.open?.(ws as Bun.ServerWebSocket<PortGatewayWsData>);
        } else {
          slotWs.open?.(ws as Bun.ServerWebSocket<WsData>);
        }
      },
      message(ws, msg) {
        if (hub && "kind" in ws.data && ws.data.kind === "hub") {
          hub.onWsMessage(ws as Bun.ServerWebSocket<HubWsData>, msg);
        } else if (hub && "kind" in ws.data && ws.data.kind === "hub-media") {
          hub.onMediaMessage(ws as Bun.ServerWebSocket<HubMediaWsData>, msg);
        } else if (hub && "kind" in ws.data && ws.data.kind === "hub-tunnel") {
          hub.onTunnelMessage(ws as Bun.ServerWebSocket<HubTunnelWsData>, msg);
        } else if (portGatewayWs && "kind" in ws.data && ws.data.kind === "port-gateway") {
          portGatewayWs.message?.(ws as Bun.ServerWebSocket<PortGatewayWsData>, msg);
        } else {
          slotWs.message?.(ws as Bun.ServerWebSocket<WsData>, msg);
        }
      },
      close(ws, code, reason) {
        if (hub && "kind" in ws.data && ws.data.kind === "hub") {
          hub.onWsClose(ws as Bun.ServerWebSocket<HubWsData>, code, reason);
        } else if (hub && "kind" in ws.data && ws.data.kind === "hub-media") {
          hub.onMediaClose(ws as Bun.ServerWebSocket<HubMediaWsData>, code, reason);
        } else if (hub && "kind" in ws.data && ws.data.kind === "hub-tunnel") {
          hub.onTunnelClose(ws as Bun.ServerWebSocket<HubTunnelWsData>, code, reason);
        } else if (portGatewayWs && "kind" in ws.data && ws.data.kind === "port-gateway") {
          portGatewayWs.close?.(ws as Bun.ServerWebSocket<PortGatewayWsData>, code, reason);
        } else {
          slotWs.close?.(ws as Bun.ServerWebSocket<WsData>, code, reason);
        }
      },
    },
  });

  stopFn = () => {
    agentConfigSync.stop();
    selfUpdater.stop();
    hub?.stop();
    lifecycle.stopBackgroundLoops();
    dashboardAuth?.close();
    server.stop(true);
  };

  return {
    server,
    state,
    lifecycle,
    proxy,
    hub,
    control,
    jobs,
    boatOAuth,
    dashboardAuth,
    selfUpdater,
    agentConfigSync,
    stop: stopFn,
  };
}

function initConfigFile(targetPath = "./sentinel.yaml"): void {
  const abs = resolve(targetPath);
  if (existsSync(abs)) {
    throw new Error(`${abs} already exists. Remove it first or edit it directly.`);
  }
  const examplePath = join(dirname(fileURLToPath(import.meta.url)), "..", "sentinel.example.yaml");
  const controlSecret = randomBytes(32).toString("hex");
  const content = readFileSync(examplePath, "utf8").replace("${CONTROL_SECRET}", controlSecret);
  writeFileSync(abs, content, { mode: 0o600 });
  console.log(`Created ${abs} with generated controlSecret.`);
  console.log("Edit `domain`, `controlHost`, and `projects`, then run `bun run start`.");
}

async function callControlApi(
  baseUrl: string,
  secret: string,
  path: string,
  body?: Record<string, unknown>,
): Promise<Record<string, unknown>> {
  const res = await fetch(`${baseUrl.replace(/\/+$/, "")}${path}`, {
    method: body ? "POST" : "GET",
    headers: {
      authorization: `Bearer ${secret}`,
      ...(body ? { "content-type": "application/json" } : {}),
    },
    body: body ? JSON.stringify(body) : undefined,
  });
  const data = (await res.json()) as Record<string, unknown>;
  if (!res.ok) {
    throw new Error(String(data.error ?? `HTTP ${res.status}`));
  }
  return data;
}

async function pollControlJob(baseUrl: string, secret: string, jobId: string): Promise<unknown> {
  while (true) {
    const job = (await callControlApi(baseUrl, secret, `/api/jobs/${encodeURIComponent(jobId)}`)) as {
      status: string;
      result?: unknown;
      error?: string;
    };
    if (job.status === "completed") return job.result;
    if (job.status === "failed") throw new Error(job.error ?? "Job failed");
    await Bun.sleep(1500);
  }
}

async function main(): Promise<void> {
  const [cmd = "serve", ...rest] = process.argv.slice(2);

  if (cmd === "init") {
    initConfigFile(rest[0]);
    return;
  }

  if (cmd === "mcp") {
    let baseUrl = process.env.SENTINEL_URL;
    let secret = process.env.CONTROL_SECRET;
    if (!baseUrl || !secret) {
      const cfg = loadConfig();
      baseUrl ??= `http://${cfg.listenHost}:${cfg.listenPort}`;
      secret ??= cfg.controlSecret;
    }
    await runStdioMcp({
      call: (path, body) => callControlApi(baseUrl!, secret!, path, body),
    });
    return;
  }

  const config = loadConfig();
  const localBase = process.env.SENTINEL_URL ?? `http://${config.listenHost}:${config.listenPort}`;

  switch (cmd) {
    case "serve": {
      // The daemon reaches Celesto on its own (reaper, chats), so it needs the key from the start
      if (config.provider?.type === "celesto" && !config.provider.apiKey) {
        throw new Error(CELESTO_MISSING_KEY_MESSAGE);
      }
      const versionWarning = hubT3VersionWarning(config);
      if (versionWarning) console.warn(versionWarning);
      if (config.provider?.type === "daytona" && !config.provider.apiKey) {
        throw new Error(DAYTONA_MISSING_KEY_MESSAGE);
      }
      const handle = createSentinelServer(config);
      console.log(`[sentinel] listening on http://${handle.server.hostname}:${handle.server.port}`);
      console.log(`[sentinel] control panel: https://${config.controlHost}`);
      if (config.hub) {
        console.log(`[sentinel] hub (1-env multiplexer): https://${config.hub.host} (max ${config.hub.maxSandboxes} sandboxes)`);
      }
      if (config.slots.length > 0) {
        console.log(
          `[sentinel] slots: ${config.slots.map((s) => `https://${s.name}.${config.domain}`).join(", ")}`,
        );
      }

      const shutdown = (sig: string) => {
        console.log(`[sentinel] received ${sig}, shutting down cleanly...`);
        handle.stop();
        process.exit(0);
      };
      process.on("SIGINT", () => shutdown("SIGINT"));
      process.on("SIGTERM", () => shutdown("SIGTERM"));
      break;
    }

    // All CLI commands talk to the running daemon (single writer of state.json!)
    case "bake": {
      const target = rest[0] ?? "base";
      const started = await callControlApi(localBase, config.controlSecret, "/api/bake", { target, async: true });
      console.log(`Baking "${target}" (job ${started.jobId})...`);
      const res = await pollControlJob(localBase, config.controlSecret, String(started.jobId));
      console.log(JSON.stringify(res, null, 2));
      break;
    }

    case "pair": {
      const slotName = rest[0];
      if (!slotName) throw new Error("Usage: sentinel pair <slot-name>");
      const res = await callControlApi(localBase, config.controlSecret, "/api/pair", { slot: slotName });
      console.log(`\nPair T3 Mobile / Desktop to slot "${slotName}" (valid 15 min):\n`);
      console.log(`  ${res.url}\n`);
      break;
    }

    case "token": {
      const [slotName = "hub", ...labelParts] = rest;
      const label = labelParts.join(" ").trim() || "machine";
      const res = await callControlApi(localBase, config.controlSecret, "/api/token", {
        slot: slotName,
        label,
      });
      console.log(JSON.stringify(res, null, 2));
      break;
    }

    case "revoke": {
      const [slotName, clientId] = rest;
      if (!slotName) throw new Error("Usage: sentinel revoke <slot-name> [client-id]");
      const res = await callControlApi(localBase, config.controlSecret, "/api/revoke", {
        slot: slotName,
        ...(clientId ? { clientId } : {}),
      });
      console.log(JSON.stringify(res, null, 2));
      break;
    }

    case "forget-session": {
      const instanceId = rest[0];
      if (!instanceId) throw new Error("Usage: sentinel forget-session <instanceId>");
      const res = await callControlApi(localBase, config.controlSecret, "/api/forget-session", { instanceId });
      console.log(JSON.stringify(res, null, 2));
      break;
    }

    case "spawn": {
      const [project, slot] = rest;
      if (!project) throw new Error("Usage: sentinel spawn <project> [slot]");
      const started = await callControlApi(localBase, config.controlSecret, "/api/spawn", {
        project,
        ...(slot ? { slot } : {}),
        async: true,
      });
      const res = await pollControlJob(localBase, config.controlSecret, String(started.jobId));
      console.log(JSON.stringify(res, null, 2));
      break;
    }

    case "wake": {
      const slot = rest[0];
      if (!slot) throw new Error("Usage: sentinel wake <slot>");
      const started = await callControlApi(localBase, config.controlSecret, "/api/wake", { slot, async: true });
      const res = await pollControlJob(localBase, config.controlSecret, String(started.jobId));
      console.log(JSON.stringify(res, null, 2));
      break;
    }

    case "sleep": {
      const slot = rest[0];
      if (!slot) throw new Error("Usage: sentinel sleep <slot>");
      const res = await callControlApi(localBase, config.controlSecret, "/api/sleep", { slot });
      console.log(JSON.stringify(res, null, 2));
      break;
    }

    case "reset": {
      const slot = rest[0];
      if (!slot) throw new Error("Usage: sentinel reset <slot>");
      const res = await callControlApi(localBase, config.controlSecret, "/api/reset", { slot });
      console.log(JSON.stringify(res, null, 2));
      break;
    }

    case "status": {
      const res = await callControlApi(localBase, config.controlSecret, "/api/status");
      console.log(JSON.stringify(res, null, 2));
      break;
    }

    case "boat-login": {
      const res = await callControlApi(localBase, config.controlSecret, "/api/boat/oauth/start", {});
      console.log(`\nOpen this URL in your browser to Sign in with Boat:\n`);
      console.log(`  ${res.url}\n`);
      break;
    }

    case "self-update": {
      const res = await callControlApi(localBase, config.controlSecret, "/api/self-update/apply", { force: rest.includes("--force") });
      console.log(JSON.stringify(res, null, 2));
      break;
    }

    default:
      console.error(
        `Unknown command "${cmd}". Commands: init | serve | mcp | bake <target> | pair <slot> | boat-login | self-update | token <hub> [label] | revoke <slot> [clientId] | forget-session <instanceId> | spawn <project> [slot] | wake <slot> | sleep <slot> | reset <slot> | status`,
      );
      process.exit(1);
  }
}

if (import.meta.main) {
  main().catch((err) => {
    console.error("[sentinel] fatal:", err instanceof Error ? err.message : err);
    process.exit(1);
  });
}
