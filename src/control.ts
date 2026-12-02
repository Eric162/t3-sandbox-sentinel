import type { AgentConfigSync } from "./agent-config-sync.ts";
import { extractBearer, safeEqual } from "./auth.ts";
import type { BoatOAuthManager } from "./boat-oauth.ts";
import { DEFAULT_MAX_PARKED_SANDBOXES, DEFAULT_PARKED_TTL_HOURS, type SentinelConfig } from "./config.ts";
import type { DashboardAuth } from "./dashboard-auth.ts";
import type { HubServer } from "./hub.ts";
import type { JobManager } from "./jobs.ts";
import type { LifecycleManager, WatchdogEventPayload } from "./lifecycle.ts";
import { PROVIDER_INSTANCE_ID_RE } from "./provider-sessions.ts";
import type { SlotProxy } from "./proxy.ts";
import {
  CloudflareAccessVerifier,
  ROBOTS_TXT,
  applySecurityHeaders,
  clientIpFromRequest,
  rateLimitedResponse,
  type AuthRateLimiter,
} from "./security.ts";
import { buildAutoProjectConfig, type StateStore } from "./state.ts";
import type { SelfUpdater } from "./self-update.ts";

/**
 * Control plane served on `https://ctrl.<domain>`:
 * - `/internal/watchdog`: authenticated with per-sandbox `watchdogSecret` (never shared across VMs!)
 * - `/api/*`: authenticated strictly via `Authorization: Bearer <controlSecret>` header (no query tokens)
 * - `/api/jobs/:id`: poll async spawn/bake/wake/reset jobs without hitting HTTP timeouts
 * - `/`: mobile-first dashboard
 */
export class ControlPlane {
  private readonly cfAccess?: CloudflareAccessVerifier;

  constructor(
    private readonly config: SentinelConfig,
    private readonly state: StateStore,
    private readonly lifecycle: LifecycleManager,
    private readonly proxy: SlotProxy,
    private readonly jobs: JobManager,
    private readonly hub?: HubServer,
    private readonly rateLimiter?: AuthRateLimiter,
    private readonly boatOAuth?: BoatOAuthManager,
    private readonly dashboardAuth?: DashboardAuth,
    private readonly selfUpdater?: SelfUpdater,
    private readonly agentConfigSync?: AgentConfigSync,
  ) {
    if (config.security?.cloudflareAccess) {
      this.cfAccess = new CloudflareAccessVerifier(config.security.cloudflareAccess);
    }
  }

  async handle(req: Request): Promise<Response> {
    const url = new URL(req.url);
    const path = url.pathname;
    const ip = clientIpFromRequest(req);

    if (req.method === "GET" && path === "/robots.txt") {
      return applySecurityHeaders(new Response(ROBOTS_TXT, { headers: { "content-type": "text/plain; charset=utf-8" } }));
    }

    if (req.method === "GET" && path === "/health") {
      return applySecurityHeaders(Response.json({ ok: true }));
    }

    // Per-sandbox watchdog callback (validates against THAT slot or hub sandbox's unique secret!)
    if (req.method === "POST" && path === "/internal/watchdog") {
      if (this.rateLimiter) {
        const limit = this.rateLimiter.check("watchdog", ip, 20, 5 * 60_000);
        if (!limit.allowed) return rateLimitedResponse(limit.retryAfterSecs);
      }
      const token = extractBearer(req.headers);
      if (!token) {
        this.rateLimiter?.recordFailure("watchdog", ip, 5 * 60_000);
        return applySecurityHeaders(Response.json({ error: "unauthorized" }, { status: 401 }));
      }

      const payload = (await req.json()) as WatchdogEventPayload;
      if (this.hub && payload.slot?.startsWith("hub:")) {
        const sb = this.state.getHubSandbox(payload.sandboxId);
        if (!sb || !sb.watchdogSecret || !safeEqual(token, sb.watchdogSecret)) {
          this.rateLimiter?.recordFailure("watchdog", ip, 5 * 60_000);
          return applySecurityHeaders(Response.json({ error: "unauthorized" }, { status: 401 }));
        }
        this.rateLimiter?.recordSuccess("watchdog", ip);
        void this.hub.handleWatchdogEvent(payload).catch((err) => {
          console.error("[control] hub watchdog event failed:", err);
        });
        return applySecurityHeaders(Response.json({ accepted: true }));
      }

      const slot = this.state.getSlot(payload.slot);
      if (!slot || !slot.watchdogSecret || slot.sandboxId !== payload.sandboxId || !safeEqual(token, slot.watchdogSecret)) {
        this.rateLimiter?.recordFailure("watchdog", ip, 5 * 60_000);
        return applySecurityHeaders(Response.json({ error: "unauthorized" }, { status: 401 }));
      }

      this.rateLimiter?.recordSuccess("watchdog", ip);
      void this.lifecycle.handleWatchdogEvent(payload).catch((err) => {
        console.error("[control] watchdog event failed:", err);
      });
      return applySecurityHeaders(Response.json({ accepted: true }));
    }

    // Optional origin-side Cloudflare Access JWT verification for Dashboard & Control API
    // (loopback CLI calls from 127.0.0.1 / ::1 stay exempt so local `sentinel status/bake/pair` always work!)
    if (this.cfAccess && !isLoopbackHost(req.headers.get("host"))) {
      const verified = await this.cfAccess.verifyRequest(req);
      if (!verified.ok) {
        return applySecurityHeaders(
          Response.json({ error: "cloudflare_access_required", detail: verified.reason }, { status: 403 }),
        );
      }
    }

    if (req.method === "GET" && path === "/auth/boat/callback") {
      if (!this.boatOAuth) {
        return applySecurityHeaders(new Response("Sign in with Boat is not configured on this Sentinel.", { status: 400 }));
      }
      try {
        await this.boatOAuth.completeCallback({
          code: url.searchParams.get("code"),
          state: url.searchParams.get("state"),
          error: url.searchParams.get("error"),
          errorDescription: url.searchParams.get("error_description"),
        });
        return applySecurityHeaders(Response.redirect(`${url.origin}/?boat_oauth=connected`, 302));
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        return applySecurityHeaders(
          Response.redirect(`${url.origin}/?boat_oauth_error=${encodeURIComponent(msg.slice(0, 200))}`, 302),
        );
      }
    }

    if (req.method === "GET" && path === "/") {
      return applySecurityHeaders(
        new Response(renderDashboardHtml(this.config), {
          headers: { "content-type": "text/html; charset=utf-8" },
        }),
        { isHtml: true },
      );
    }

    // Better Auth + SQLite routes for dashboard login (Sign in with Boat + Email/Password + sessions)
    if (path === "/api/auth" || path.startsWith("/api/auth/")) {
      if (!this.dashboardAuth) {
        return applySecurityHeaders(Response.json({ error: "dashboard_auth_disabled" }, { status: 404 }));
      }
      return applySecurityHeaders(await this.dashboardAuth.handle(req));
    }

    // Public non-secret dashboard auth state (tells the UI whether to show login vs signed-in bar)
    if (req.method === "GET" && path === "/api/dashboard-auth") {
      if (!this.dashboardAuth) {
        return applySecurityHeaders(
          Response.json({ enabled: false, boatOAuthEnabled: Boolean(this.boatOAuth), hasOwner: false, allowSignUp: false, user: null }),
        );
      }
      return applySecurityHeaders(Response.json(await this.dashboardAuth.getStatus(req.headers)));
    }

    // Control API: accepts Bearer `<controlSecret>` (CLI/MCP) OR a valid Better Auth HttpOnly session cookie
    if (path.startsWith("/api/")) {
      if (this.rateLimiter) {
        const limit = this.rateLimiter.check("ctrl-api", ip, 10, 5 * 60_000);
        if (!limit.allowed) return rateLimitedResponse(limit.retryAfterSecs);
      }
      const token = extractBearer(req.headers);
      const bearerOk = Boolean(token && safeEqual(token, this.config.controlSecret));
      const sessionUser = !bearerOk && this.dashboardAuth ? await this.dashboardAuth.getSessionUser(req.headers) : null;
      if (!bearerOk && !sessionUser) {
        this.rateLimiter?.recordFailure("ctrl-api", ip, 5 * 60_000);
        return applySecurityHeaders(Response.json({ error: "unauthorized" }, { status: 401 }));
      }
      this.rateLimiter?.recordSuccess("ctrl-api", ip);
      return applySecurityHeaders(await this.handleApi(req, url, path));
    }

    return applySecurityHeaders(new Response("Not found", { status: 404 }));
  }

  private async handleApi(req: Request, url: URL, path: string): Promise<Response> {
    try {
      if (req.method === "GET" && path === "/api/status") {
        const slots = this.state.listSlots().map((s) => ({
          name: s.name,
          label: s.label,
          url: `https://${s.name}.${this.config.domain}`,
          phase: s.phase,
          generation: s.generation,
          project: s.project,
          snapshot: s.snapshot,
          sandboxId: s.sandboxId,
          klavAgent: s.klavAgentName,
          pairedClients: s.clients.map((c) => ({ id: c.id, label: c.label, pairedAt: c.pairedAt })),
          createdAt: s.createdAt,
          lastHeartbeatAt: s.lastHeartbeatAt,
          sleepingSince: s.sleepingSince,
          lastError: s.lastError,
        }));
        const allProjects = this.state.getAllProjects(this.config);
        const projects = Object.entries(allProjects).map(([name, p]) => {
          const bake = this.state.getBake(name);
          return {
            name,
            repo: p.repo ?? null,
            workdir: p.workdir,
            size: p.size ?? this.config.boat.defaultSize,
            snapshot: p.snapshot,
            klavProject: p.klav?.project ?? (p.klav?.profiles ? p.klav.profiles.join(",") : null),
            dynamic: !Object.prototype.hasOwnProperty.call(this.config.projects, name),
            lastBakeAt: bake?.bakedAt ?? null,
            t3Version: bake?.t3Version ?? null,
          };
        });
        const baseBake = this.state.getBake("base");
        const hubState = this.state.getHub();
        const hubInfo =
          this.config.hub && hubState
            ? {
                url: `https://${this.config.hub.host}`,
                label: hubState.label,
                environmentId: hubState.environmentId,
                maxSandboxes: this.config.hub.maxSandboxes,
                maxParkedSandboxes: this.config.hub.maxParkedSandboxes ?? DEFAULT_MAX_PARKED_SANDBOXES,
                parkedTtlHours: this.config.boat.parkedTtlHours ?? DEFAULT_PARKED_TTL_HOURS,
                pairedClients: hubState.clients.map((c) => ({ id: c.id, label: c.label, pairedAt: c.pairedAt })),
                sandboxes: this.state.listHubSandboxes().map((sb) => ({
                  sandboxId: sb.sandboxId,
                  project: sb.project,
                  phase: sb.phase,
                  threadIds: sb.threadIds,
                  klavAgent: sb.klavAgentName,
                  createdAt: sb.createdAt,
                  lastHeartbeatAt: sb.lastHeartbeatAt,
                  sleepingSince: sb.sleepingSince,
                  sleepReason: sb.sleepReason ?? null,
                  parkedAt: sb.parkedAt ?? null,
                })),
              }
            : null;
        const provider = this.lifecycle.getProvider();
        return Response.json({
          provider: {
            name: provider.name,
            capabilities: Array.from(provider.capabilities),
          },
          t3: this.config.t3,
          wakePolicy: this.config.wakePolicy,
          baseSnapshot: {
            name: this.config.boat.baseSnapshot,
            lastBakeAt: baseBake?.bakedAt ?? null,
            t3Version: baseBake?.t3Version ?? null,
            syncHash: baseBake?.syncManifest?.rootHash ? baseBake.syncManifest.rootHash.slice(0, 12) : null,
            syncedFileCount: baseBake?.syncManifest ? Object.keys(baseBake.syncManifest.files).length : 0,
          },
          boatOAuth: this.boatOAuth ? this.boatOAuth.getStatus() : { configured: false, connected: false },
          mcpProxy: this.config.mcpProxy
            ? { host: this.config.mcpProxy.host, servers: Object.keys(this.config.mcpProxy.servers).sort() }
            : null,
          selfUpdate: this.selfUpdater ? this.selfUpdater.getStatus() : null,
          agentConfigSync: this.agentConfigSync ? this.agentConfigSync.getStatus() : null,
          ...(hubInfo ? { hub: hubInfo } : {}),
          slots,
          projects,
          pendingDeletes: this.state.listPendingDeletes().length,
        });
      }

      if (req.method === "GET" && path === "/api/self-update") {
        return Response.json(this.selfUpdater ? this.selfUpdater.getStatus() : { enabled: false });
      }

      if (req.method === "POST" && path === "/api/self-update/check") {
        if (!this.selfUpdater) return Response.json({ ok: false, error: "self_update_unavailable" }, { status: 400 });
        return Response.json({ ok: true, ...(await this.selfUpdater.check()) });
      }

      if (req.method === "POST" && path === "/api/self-update/apply") {
        if (!this.selfUpdater) return Response.json({ ok: false, error: "self_update_unavailable" }, { status: 400 });
        const body = (await req.json().catch(() => ({}))) as { force?: boolean };
        const result = await this.selfUpdater.apply({ force: body.force === true });
        return Response.json(result, { status: result.ok ? 200 : 400 });
      }

      if (req.method === "GET" && path === "/api/jobs") {
        return Response.json({ jobs: this.jobs.list() });
      }

      const jobMatch = /^\/api\/jobs\/([^/]+)$/.exec(path);
      if (req.method === "GET" && jobMatch) {
        const job = this.jobs.get(jobMatch[1]);
        if (!job) return Response.json({ error: "job_not_found" }, { status: 404 });
        return Response.json(job);
      }

      if (req.method === "POST" && path === "/api/spawn") {
        const body = (await req.json()) as {
          project: string;
          slot?: string;
          replace?: boolean;
          prompt?: string;
          title?: string;
          provider?: string;
          model?: string;
          runtimeMode?: "approval-required" | "auto-accept-edits" | "auto" | "full-access";
          idempotencyKey?: string;
          async?: boolean;
        };
        const runSpawn = async () => {
          const res = await this.lifecycle.spawn(body.project, {
            slot: body.slot,
            replace: body.replace,
            prompt: body.prompt,
            title: body.title,
            provider: body.provider,
            model: body.model,
            runtimeMode: body.runtimeMode,
          });
          return {
            ok: true,
            slot: res.slot.name,
            label: res.slot.label,
            url: `https://${res.slot.name}.${this.config.domain}`,
            sandboxId: res.slot.sandboxId,
            project: res.slot.project,
            klavAgent: res.slot.klavAgentName,
            projectId: res.projectId,
            threadId: res.threadId,
            launchError: res.launchError,
          };
        };

        const isAsync = body.async === true || url.searchParams.get("async") === "1";
        if (isAsync) {
          const job = this.jobs.start("spawn", runSpawn, body.idempotencyKey);
          return Response.json({ ok: true, jobId: job.id, status: job.status }, { status: 202 });
        }
        return Response.json(await runSpawn());
      }

      if (req.method === "POST" && path === "/api/bake") {
        const body = (await req.json()) as { target: string; async?: boolean; idempotencyKey?: string };
        const isAsync = body.async === true || url.searchParams.get("async") === "1";
        if (isAsync) {
          const job = this.jobs.start("bake", () => this.lifecycle.bake(body.target), body.idempotencyKey);
          return Response.json({ ok: true, jobId: job.id, status: job.status }, { status: 202 });
        }
        const result = await this.lifecycle.bake(body.target);
        return Response.json({ ok: true, target: body.target, ...result });
      }

      if (req.method === "POST" && path === "/api/wake") {
        const body = (await req.json()) as { slot: string; async?: boolean };
        if (body.async === true || url.searchParams.get("async") === "1") {
          const job = this.jobs.start("wake", async () => {
            const slot = await this.lifecycle.wake(body.slot);
            return { ok: true, slot: slot.name, phase: slot.phase };
          });
          return Response.json({ ok: true, jobId: job.id, status: job.status }, { status: 202 });
        }
        const slot = await this.lifecycle.wake(body.slot);
        return Response.json({ ok: true, slot: slot.name, phase: slot.phase });
      }

      if (req.method === "POST" && path === "/api/sleep") {
        const body = (await req.json()) as { slot: string };
        const slot = await this.lifecycle.sleep(body.slot);
        return Response.json({ ok: true, slot: slot.name, phase: slot.phase });
      }

      if (req.method === "POST" && path === "/api/reset") {
        const body = (await req.json()) as { slot: string };
        if (this.hub && body.slot === "hub") {
          for (const sb of this.state.listHubSandboxes()) {
            await this.hub.destroyHubSandbox(sb.sandboxId, "api-reset-all");
          }
          return Response.json({ ok: true, slot: "hub", phase: "empty" });
        }
        if (this.hub && body.slot.startsWith("hub:")) {
          const sbId = body.slot.slice(4);
          await this.hub.destroyHubSandbox(sbId, "api-reset");
          return Response.json({ ok: true, slot: body.slot, phase: "empty" });
        }
        const slot = await this.lifecycle.destroy(body.slot, "api-reset");
        return Response.json({ ok: true, slot: slot.name, phase: slot.phase });
      }

      if (req.method === "POST" && path === "/api/pair") {
        const body = (await req.json()) as { slot: string };
        if (body.slot === "hub") {
          if (!this.hub) return Response.json({ ok: false, error: "Hub is not enabled in sentinel.yaml" }, { status: 400 });
          const pair = this.hub.createPairingLink();
          return Response.json({ ok: true, slot: "hub", ...pair });
        }
        const pair = this.proxy.createPairingLink(body.slot);
        return Response.json({ ok: true, slot: body.slot, ...pair });
      }

      if (req.method === "POST" && path === "/api/token") {
        const body = (await req.json()) as { slot?: string; label?: string };
        const slot = body.slot ?? "hub";
        if (slot !== "hub") {
          return Response.json({ ok: false, error: "Machine tokens are currently supported for slot \"hub\" only." }, { status: 400 });
        }
        if (!this.hub || !this.config.hub) {
          return Response.json({ ok: false, error: "Hub is not enabled in sentinel.yaml" }, { status: 400 });
        }
        const minted = this.hub.mintClientToken(body.label ?? "machine");
        return Response.json({
          ok: true,
          slot: "hub",
          mcpUrl: `https://${this.config.hub.host}/mcp`,
          ...minted,
        });
      }

      const resizeMatch = /^\/api\/hub\/sandboxes\/([^/]+)\/resize$/.exec(path);
      if (req.method === "POST" && resizeMatch) {
        if (!this.hub) return Response.json({ ok: false, error: "Hub is not enabled in sentinel.yaml" }, { status: 400 });
        const sandboxId = decodeURIComponent(resizeMatch[1]);
        let body: { size?: unknown; autoContinue?: unknown };
        try {
          body = (await req.json()) as { size?: unknown; autoContinue?: unknown };
        } catch {
          return Response.json({ ok: false, error: "Invalid JSON body" }, { status: 400 });
        }
        const size = typeof body.size === "string" ? body.size.trim() : "";
        if (!size) {
          return Response.json({ ok: false, error: 'Missing or invalid required string "size"' }, { status: 400 });
        }
        if (body.autoContinue !== undefined && typeof body.autoContinue !== "boolean") {
          return Response.json({ ok: false, error: '"autoContinue" must be true or false' }, { status: 400 });
        }
        if (!this.state.getHubSandbox(sandboxId)) {
          return Response.json({ ok: false, error: `Hub sandbox "${sandboxId}" not found` }, { status: 404 });
        }
        const result = await this.hub.upsizeHubSandbox(sandboxId, size, {
          trigger: "control-api",
          autoContinue: body.autoContinue as boolean | undefined,
          force: true,
        });
        if (!result.ok && result.skipped === "not-found") {
          return Response.json({ ...result, error: result.error ?? `Hub sandbox "${sandboxId}" not found` }, { status: 404 });
        }
        return Response.json(result);
      }

      if (req.method === "POST" && path === "/api/projects") {
        const body = (await req.json()) as {
          repo: string;
          name?: string;
          workdir?: string;
          size?: string;
          klavProfiles?: string[];
          klavTtl?: string;
          klavAnthropicProfile?: string;
          klavOpenaiProfile?: string;
          git?: { userName?: string; userEmail?: string };
          defaultProvider?: string;
          defaultModel?: string;
          bake?: boolean;
        };
        const { name, project } = buildAutoProjectConfig(body);
        this.state.addDynamicProject(name, project);
        this.hub?.notifyProjectAdded(name);
        if (body.bake !== false) {
          const job = this.jobs.start("bake", () => this.lifecycle.bake(name));
          return Response.json(
            { ok: true, name, project, jobId: job.id, status: job.status },
            { status: 202 },
          );
        }
        return Response.json({ ok: true, name, project });
      }

      const deleteProjMatch = /^\/api\/projects\/([^/]+)$/.exec(path);
      if (req.method === "DELETE" && deleteProjMatch) {
        const projName = decodeURIComponent(deleteProjMatch[1]);
        if (Object.prototype.hasOwnProperty.call(this.config.projects, projName)) {
          return Response.json(
            { ok: false, error: `Project "${projName}" is defined in sentinel.yaml and cannot be deleted dynamically.` },
            { status: 400 },
          );
        }
        const removedHubId = this.state.removeDynamicProject(projName);
        if (!removedHubId && !this.state.getAllProjects(this.config)[projName]) {
          return Response.json({ ok: false, error: `Dynamic project "${projName}" not found` }, { status: 404 });
        }
        if (removedHubId) {
          this.hub?.notifyProjectRemoved(removedHubId);
        }
        return Response.json({ ok: true, removed: projName });
      }

      if (req.method === "GET" && path === "/api/boat/oauth/status") {
        return Response.json(this.boatOAuth ? this.boatOAuth.getStatus() : { configured: false, connected: false });
      }

      if (req.method === "POST" && path === "/api/boat/oauth/start") {
        if (!this.boatOAuth) {
          return Response.json(
            { ok: false, error: "Sign in with Boat is not configured (set provider.type: boat-api and clientId)" },
            { status: 400 },
          );
        }
        const { url: authorizeUrl, state } = this.boatOAuth.createAuthorizeUrl();
        return Response.json({ ok: true, url: authorizeUrl, state });
      }

      if (req.method === "POST" && path === "/api/boat/oauth/org") {
        if (!this.boatOAuth) return Response.json({ ok: false, error: "Sign in with Boat is not configured" }, { status: 400 });
        const body = (await req.json()) as { org?: string | null };
        const status = this.boatOAuth.setActiveOrg(typeof body.org === "string" ? body.org : null);
        return Response.json({ ok: true, boatOAuth: status });
      }

      if (req.method === "POST" && path === "/api/boat/oauth/disconnect") {
        if (!this.boatOAuth) return Response.json({ ok: false, error: "Sign in with Boat is not configured" }, { status: 400 });
        await this.boatOAuth.disconnect();
        return Response.json({ ok: true, boatOAuth: this.boatOAuth.getStatus() });
      }

      if (req.method === "POST" && path === "/api/forget-session") {
        const body = (await req.json()) as { instanceId?: unknown };
        const instanceId = typeof body.instanceId === "string" ? body.instanceId.trim() : "";
        if (!PROVIDER_INSTANCE_ID_RE.test(instanceId)) {
          return Response.json({ ok: false, error: "Invalid provider instance ID" }, { status: 400 });
        }
        const { removed } = this.lifecycle.providerSessions.forget(instanceId);
        return Response.json({ ok: true, instanceId, removed });
      }

      if (req.method === "POST" && path === "/api/revoke") {
        const body = (await req.json()) as { slot: string; clientId?: string };
        if (body.slot === "hub") {
          const hub = this.state.updateHub((h) => {
            h.clients = body.clientId ? h.clients.filter((c) => c.id !== body.clientId) : [];
          });
          return Response.json({ ok: true, slot: "hub", pairedClients: hub.clients.length });
        }
        const slot = this.state.updateSlot(body.slot, (s) => {
          s.clients = body.clientId ? s.clients.filter((c) => c.id !== body.clientId) : [];
        });
        return Response.json({ ok: true, slot: slot.name, pairedClients: slot.clients.length });
      }

      return Response.json({ error: "not_found" }, { status: 404 });
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      return Response.json({ ok: false, error: msg }, { status: 400 });
    }
  }
}

function isLoopbackHost(hostHeader: string | null): boolean {
  if (!hostHeader) return false;
  const host = hostHeader.split(":")[0].toLowerCase();
  return host === "127.0.0.1" || host === "localhost" || host === "::1";
}

function renderDashboardHtml(config: SentinelConfig): string {
  const defaultSize = config.boat.defaultSize;
  return `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>t3-boat-sentinel</title>
  <style>
    :root { color-scheme: dark; --bg: #0c0d10; --card: #15171d; --border: #262a34; --fg: #eceff4; --muted: #8b93a6; --accent: #f59e0b; --green: #22c55e; --red: #ef4444; --blue: #38bdf8; }
    * { box-sizing: border-box; }
    body { margin: 0; font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--fg); padding: 16px; max-width: 780px; margin-inline: auto; }
    h1 { font-size: 1.3rem; margin: 0 0 4px; }
    h2 { font-size: 0.95rem; margin: 0 0 10px; font-weight: 600; }
    .sub { color: var(--muted); font-size: 0.875rem; margin-bottom: 16px; }
    .card { background: var(--card); border: 1px solid var(--border); border-radius: 12px; padding: 14px; margin-bottom: 12px; }
    .subcard { background: #101218; border: 1px solid var(--border); border-radius: 10px; padding: 10px 12px; margin-top: 8px; }
    .row { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; justify-content: space-between; }
    .row-left { display: flex; gap: 8px; flex-wrap: wrap; align-items: center; }
    button, select, input { font: inherit; border-radius: 8px; border: 1px solid var(--border); background: #1d2028; color: var(--fg); padding: 7px 12px; font-size: 0.88rem; }
    button { cursor: pointer; font-weight: 500; }
    button.primary { background: var(--accent); color: #111; border-color: var(--accent); }
    button.danger { border-color: #7f1d1d; color: #fca5a5; }
    button.sm { padding: 5px 10px; font-size: 0.8rem; }
    .badge { font-size: 0.72rem; padding: 2px 8px; border-radius: 999px; border: 1px solid var(--border); }
    .badge.running { border-color: var(--green); color: var(--green); }
    .badge.sleeping { border-color: var(--accent); color: var(--accent); }
    .badge.provisioning { border-color: var(--blue); color: var(--blue); }
    .badge.empty { color: var(--muted); }
    .meta { color: var(--muted); font-size: 0.8rem; margin-top: 4px; word-break: break-all; }
    .toast { margin: 10px 0; padding: 10px 12px; border-radius: 8px; background: #1e293b; font-size: 0.85rem; white-space: pre-wrap; display: none; }
    .toast.show { display: block; }
    label.chk { display: inline-flex; align-items: center; gap: 6px; font-size: 0.82rem; color: var(--muted); cursor: pointer; }
  </style>
</head>
<body>
  <div class="row" style="margin-bottom:4px">
    <div>
      <h1>t3-boat-sentinel</h1>
      <div class="sub" style="margin-bottom:0">1 chat = 1 disposable Boat VM · immutable golden snapshots · zero-trust proxies</div>
    </div>
    <div id="userBar" class="row-left" style="display:none"></div>
  </div>
  <div style="height:12px"></div>

  <div id="toast" class="toast"></div>

  <div id="authCard" class="card" style="display:none">
    <h2 id="authTitle">Sign in to Sentinel</h2>
    <div id="boatSignInWrap" style="margin-bottom:12px;display:none">
      <button class="primary" style="width:100%" onclick="signInWithBoat()">Sign in with Boat</button>
      <div class="meta" style="text-align:center;margin-top:6px">Logs you in &amp; connects your Boat account via OAuth 2 + PKCE</div>
    </div>
    <div id="emailAuthWrap" style="display:none">
      <div class="row" style="margin-bottom:8px">
        <input id="authName" type="text" placeholder="Your name" style="flex:1;min-width:140px;display:none" />
        <input id="authEmail" type="email" placeholder="Email" style="flex:1;min-width:180px" />
        <input id="authPassword" type="password" placeholder="Password (min 8 chars)" style="flex:1;min-width:160px" />
        <button id="authSubmitBtn" class="primary" onclick="submitEmailAuth()">Sign in</button>
      </div>
      <div id="authModeHint" class="meta"></div>
    </div>
    <details style="margin-top:10px">
      <summary class="meta" style="cursor:pointer">Or authenticate with Control Secret (API token)</summary>
      <div class="row" style="margin-top:8px">
        <input id="token" type="password" placeholder="Control secret (stored locally in browser)" style="flex:1;min-width:180px" />
        <button onclick="saveToken()">Use Secret</button>
      </div>
    </details>
  </div>

  <div id="dashboardContent" style="display:none">
    <div id="selfUpdate"></div>
    <div id="boatOAuth"></div>
    <div id="hub"></div>

    <div class="card">
      <h2>+ Add GitHub Repo (no YAML edits)</h2>
      <div class="row" style="margin-bottom:8px">
        <input id="repoInput" type="text" placeholder="owner/repo or https://github.com/owner/repo.git" style="flex:2;min-width:220px" />
        <select id="repoSize">
          <option value="">Size: ${defaultSize} (default)</option>
          <option value="default">default (2vCPU/4GB)</option>
          <option value="medium">medium</option>
          <option value="large">large (4vCPU/8GB)</option>
        </select>
        <button class="primary" onclick="addRepo()">Add &amp; Bake</button>
      </div>
      <label class="chk"><input id="repoBake" type="checkbox" checked /> Immediately bake immutable <code>env-&lt;repo&gt;</code> snapshot</label>
    </div>

    <div id="projects"></div>
    <div id="slots"></div>
  </div>

  <script>
    const tokenEl = document.getElementById('token');
    tokenEl.value = localStorage.getItem('t3_sentinel_token') || '';
    let authState = { enabled: false, boatOAuthEnabled: false, hasOwner: false, allowSignUp: false, user: null };
    let isSignUpMode = false;
    function saveToken() { localStorage.setItem('t3_sentinel_token', tokenEl.value.trim()); boot(); }
    function toast(msg) { const el = document.getElementById('toast'); el.textContent = msg; el.classList.add('show'); }
    function esc(s) { return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
    async function api(path, body, method) {
      const t = tokenEl.value.trim();
      const headers = { ...(body ? {'content-type':'application/json'} : {}) };
      if (!authState.user && t) headers['authorization'] = 'Bearer ' + t;
      const res = await fetch(path, {
        method: method || (body ? 'POST' : 'GET'),
        credentials: 'same-origin',
        headers,
        body: body ? JSON.stringify(body) : undefined,
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || ('HTTP ' + res.status));
      return data;
    }
    async function pollJob(jobId) {
      while (true) {
        await new Promise(r => setTimeout(r, 1500));
        const job = await api('/api/jobs/' + jobId);
        if (job.status === 'completed') return job.result;
        if (job.status === 'failed') throw new Error(job.error || 'Job failed');
      }
    }
    async function signInWithBoat() {
      try {
        const res = await fetch('/api/auth/sign-in/social', {
          method: 'POST',
          credentials: 'same-origin',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ provider: 'boat', callbackURL: '/?boat_oauth=connected' }),
        });
        const data = await res.json();
        if (!res.ok || !data.url) throw new Error(data.message || data.error || ('HTTP ' + res.status));
        window.location.href = data.url;
      } catch (e) { toast('Sign in with Boat failed: ' + e.message); }
    }
    async function submitEmailAuth() {
      const email = document.getElementById('authEmail').value.trim();
      const password = document.getElementById('authPassword').value;
      const name = document.getElementById('authName').value.trim() || email.split('@')[0] || 'Owner';
      if (!email || !password) return toast('Enter email and password.');
      const endpoint = isSignUpMode ? '/api/auth/sign-up/email' : '/api/auth/sign-in/email';
      const payload = isSignUpMode ? { name, email, password } : { email, password };
      try {
        const res = await fetch(endpoint, {
          method: 'POST',
          credentials: 'same-origin',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify(payload),
        });
        const data = await res.json().catch(() => ({}));
        if (!res.ok) throw new Error(data.message || data.error || ('HTTP ' + res.status));
        toast(isSignUpMode ? 'Owner account created & signed in.' : 'Signed in.');
        await boot();
      } catch (e) { toast('Auth error: ' + e.message); }
    }
    async function signOut() {
      try {
        await fetch('/api/auth/sign-out', { method: 'POST', credentials: 'same-origin', headers: { 'content-type': 'application/json' }, body: '{}' });
      } catch {}
      localStorage.removeItem('t3_sentinel_token');
      tokenEl.value = '';
      toast('Signed out.');
      await boot();
    }
    function renderAuthUi() {
      const signedIn = Boolean(authState.user) || Boolean(tokenEl.value.trim());
      document.getElementById('authCard').style.display = signedIn ? 'none' : 'block';
      document.getElementById('dashboardContent').style.display = signedIn ? 'block' : 'none';
      const userBar = document.getElementById('userBar');
      if (signedIn) {
        const label = authState.user ? authState.user.email : 'Control Secret';
        userBar.style.display = 'flex';
        userBar.innerHTML = \`<span class="badge running">\${esc(label)}</span><button class="sm" onclick="signOut()">Sign out</button>\`;
      } else {
        userBar.style.display = 'none';
        document.getElementById('boatSignInWrap').style.display = authState.boatOAuthEnabled ? 'block' : 'none';
        document.getElementById('emailAuthWrap').style.display = authState.enabled ? 'block' : 'none';
        isSignUpMode = !authState.hasOwner;
        document.getElementById('authTitle').textContent = isSignUpMode ? 'Create Sentinel Owner Account' : 'Sign in to Sentinel';
        document.getElementById('authName').style.display = isSignUpMode ? 'block' : 'none';
        document.getElementById('authSubmitBtn').textContent = isSignUpMode ? 'Create Owner' : 'Sign in';
        document.getElementById('authModeHint').textContent = isSignUpMode
          ? 'First account becomes the sole Sentinel owner (stored in local SQLite via Better Auth).'
          : 'Backed by Better Auth + SQLite (HttpOnly session cookie).';
      }
    }
    async function boot() {
      try {
        const res = await fetch('/api/dashboard-auth', { credentials: 'same-origin' });
        if (res.ok) authState = await res.json();
      } catch {}
      renderAuthUi();
      if (authState.user || tokenEl.value.trim()) await load();
    }
    async function load() {
      if (!authState.user && !tokenEl.value.trim()) return;
      try {
        const data = await api('/api/status');
        // -1. Sentinel Self-Update banner (shows when update available)
        const su = data.selfUpdate;
        if (su && su.updateAvailable) {
          document.getElementById('selfUpdate').innerHTML = \`
            <div class="card">
              <div class="row">
                <div class="row-left">
                  <strong>Sentinel Update Available</strong>
                  <span class="badge running">\${esc(su.currentCommit || '?')} → \${esc(su.latestCommit || '?')} (\${su.commitsBehind} commit\${su.commitsBehind === 1 ? '' : 's'})</span>
                </div>
                <div class="row-left">
                  <button class="primary sm" onclick="applySelfUpdate()">Update &amp; Restart</button>
                </div>
              </div>
              <div class="meta">\${su.autoApply ? 'Auto-update is enabled (will apply automatically when idle).' : 'Click Update & Restart to apply now.'}</div>
            </div>
          \`;
        } else {
          document.getElementById('selfUpdate').innerHTML = '';
        }

        // 0. Sign in with Boat (OAuth 2 + PKCE) card
        const oa = data.boatOAuth;
        if (oa && oa.configured) {
          const who = oa.account ? (oa.account.email || oa.account.name || oa.account.id || 'Connected') : 'Connected';
          const orgOptions = (oa.orgs || []).map(o => \`<option value="\${esc(o.id)}" \${oa.activeOrg === o.id ? 'selected' : ''}>\${esc(o.name)}</option>\`).join('');
          document.getElementById('boatOAuth').innerHTML = \`
            <div class="card">
              <div class="row">
                <div class="row-left">
                  <strong>Sign in with Boat</strong>
                  <span class="badge \${oa.connected ? 'running' : 'empty'}">\${oa.connected ? 'connected · ' + esc(who) : 'not connected'}</span>
                </div>
                <div class="row-left">
                  \${oa.connected
                    ? \`<button class="sm" onclick="startBoatOAuth()">Reconnect</button><button class="danger sm" onclick="disconnectBoatOAuth()">Disconnect</button>\`
                    : \`<button class="primary sm" onclick="startBoatOAuth()">Sign in with Boat</button>\`}
                </div>
              </div>
              \${oa.connected && (oa.orgs || []).length > 0 ? \`
                <div class="row" style="margin-top:8px">
                  <span class="meta" style="margin:0">Active Boat org:</span>
                  <select onchange="setBoatOrg(this.value)">
                    <option value="">Personal / Default</option>
                    \${orgOptions}
                  </select>
                </div>\` : ''}
              \${oa.connected && (oa.scopes || []).length > 0 ? \`<div class="meta">Scopes: \${esc(oa.scopes.join(', '))}</div>\` : ''}
            </div>
          \`;
        } else {
          document.getElementById('boatOAuth').innerHTML = '';
        }
        // 1. Hub card
        if (data.hub) {
          const h = data.hub;
          const sbs = h.sandboxes || [];
          document.getElementById('hub').innerHTML = \`
            <div class="card">
              <div class="row">
                <div class="row-left">
                  <strong>Hub: \${esc(h.label)}</strong>
                  <span class="badge running">\${sbs.length} / \${h.maxSandboxes} VMs</span>
                  <span class="badge">\${h.pairedClients.length} paired device\${h.pairedClients.length === 1 ? '' : 's'}</span>
                </div>
                <div class="row-left">
                  <button class="primary sm" onclick="pair('hub')">Pair Device</button>
                  \${sbs.length > 0 ? \`<button class="danger sm" onclick="act('/api/reset',{slot:'hub'})">Destroy All</button>\` : ''}
                </div>
              </div>
              <div class="meta">\${esc(h.url)} · default size: \${esc(data.t3?.channel || '')} · pending deletes: \${data.pendingDeletes}</div>
              \${sbs.length === 0
                ? '<div class="meta" style="margin-top:10px">No active sandboxes ($0/hr). Start a chat in T3 Code Desktop or Mobile to auto-spawn a fresh Boat VM.</div>'
                : sbs.map(sb => \`
                  <div class="subcard">
                    <div class="row">
                      <div class="row-left">
                        <strong>\${esc(sb.project)}</strong>
                        <span class="badge \${esc(sb.phase)}">\${esc(sb.phase)}</span>
                        <span class="meta" style="margin:0">\${esc(sb.sandboxId)}</span>
                      </div>
                      <button class="danger sm" onclick="act('/api/reset',{slot:'hub:\${esc(sb.sandboxId)}'})">Destroy</button>
                    </div>
                    <div class="meta">threads: \${(sb.threadIds || []).length}\${sb.klavAgent ? ' · klav: ' + esc(sb.klavAgent) : ''} · created: \${sb.createdAt ? new Date(sb.createdAt).toLocaleTimeString() : '-'}</div>
                  </div>
                \`).join('')}
            </div>
          \`;
        } else {
          document.getElementById('hub').innerHTML = '';
        }

        // 2. Projects & Golden Snapshots
        const base = data.baseSnapshot || {};
        document.getElementById('projects').innerHTML = \`
          <div class="card">
            <div class="row" style="margin-bottom:8px">
              <h2 style="margin:0">Projects &amp; Immutable Golden Snapshots</h2>
              <button class="sm" onclick="bake('base')">Bake \${esc(base.name || 'base-t3')}</button>
            </div>
            <div class="meta">Base: \${esc(base.name || 'base-t3')} · \${esc(base.t3Version || 'not baked')} · \${base.lastBakeAt ? new Date(base.lastBakeAt).toLocaleString() : 'never'}</div>
            \${(data.projects || []).map(p => \`
              <div class="subcard">
                <div class="row">
                  <div class="row-left">
                    <strong>\${esc(p.name)}</strong>
                    <span class="badge">\${esc(p.snapshot)}</span>
                    <span class="badge">\${esc(p.size)}</span>
                    \${p.dynamic ? '<span class="badge">dynamic</span>' : ''}
                  </div>
                  <div class="row-left">
                    <button class="sm" onclick="bake('\${esc(p.name)}')">Bake</button>
                    \${p.dynamic ? \`<button class="danger sm" onclick="removeProject('\${esc(p.name)}')">Remove</button>\` : ''}
                  </div>
                </div>
                <div class="meta">\${p.repo ? esc(p.repo) + ' · ' : ''}last bake: \${p.lastBakeAt ? new Date(p.lastBakeAt).toLocaleString() : 'not baked yet'}\${p.klavProject ? ' · klav: ' + esc(p.klavProject) : ''}</div>
              </div>
            \`).join('')}
          </div>
        \`;

        // 3. Legacy slots (only if configured)
        if ((data.slots || []).length > 0) {
          document.getElementById('slots').innerHTML = \`
            <div class="card">
              <h2>Legacy Fixed Slots</h2>
              \${data.slots.map(s => \`
                <div class="subcard">
                  <div class="row">
                    <strong>\${esc(s.label)} <span class="badge \${esc(s.phase)}">\${esc(s.phase)}</span></strong>
                    <div class="row-left">
                      \${s.phase === 'sleeping' ? \`<button class="sm" onclick="act('/api/wake',{slot:'\${esc(s.name)}',async:true},true)">Wake</button>\` : ''}
                      \${s.phase === 'running' ? \`<button class="sm" onclick="act('/api/sleep',{slot:'\${esc(s.name)}'})">Sleep</button>\` : ''}
                      \${s.sandboxId ? \`<button class="danger sm" onclick="act('/api/reset',{slot:'\${esc(s.name)}'})">Reset</button>\` : ''}
                      <button class="sm" onclick="pair('\${esc(s.name)}')">Pair</button>
                    </div>
                  </div>
                  <div class="meta">\${esc(s.url)} · project: \${esc(s.project || 'free')} · paired: \${s.pairedClients.length}</div>
                  \${s.lastError ? \`<div class="meta" style="color:#fca5a5">Error: \${esc(s.lastError)}</div>\` : ''}
                </div>
              \`).join('')}
            </div>
          \`;
        } else {
          document.getElementById('slots').innerHTML = '';
        }
      } catch (e) { toast('Error: ' + e.message); }
    }
    async function addRepo() {
      const repo = document.getElementById('repoInput').value.trim();
      const size = document.getElementById('repoSize').value || undefined;
      const bakeNow = document.getElementById('repoBake').checked;
      if (!repo) return toast('Enter owner/repo or git URL first.');
      toast('Adding ' + repo + (bakeNow ? ' and baking immutable snapshot (1-3 min)...' : '...'));
      try {
        const res = await api('/api/projects', { repo, size, bake: bakeNow });
        document.getElementById('repoInput').value = '';
        load();
        if (res.jobId) {
          const r = await pollJob(res.jobId);
          toast('Project "' + res.name + '" added & snapshot ' + r.snapshot + ' ready!');
          load();
        } else {
          toast('Project "' + res.name + '" added (pushed live to T3 Code).');
        }
      } catch (e) { toast('Error: ' + e.message); }
    }
    async function removeProject(name) {
      if (!confirm('Remove dynamic project "' + name + '"?')) return;
      try {
        await api('/api/projects/' + encodeURIComponent(name), null, 'DELETE');
        toast('Removed project "' + name + '".');
        load();
      } catch (e) { toast('Error: ' + e.message); }
    }
    async function act(ep, body, isJob) {
      toast('Running ' + ep + '...');
      try {
        const r = await api(ep, body);
        if (isJob && r.jobId) await pollJob(r.jobId);
        toast('Done.');
        load();
      } catch (e) { toast('Error: ' + e.message); }
    }
    async function pair(slot) {
      try {
        const r = await api('/api/pair', { slot });
        await navigator.clipboard?.writeText(r.url).catch(() => {});
        toast('Pairing link (copied, valid 15 min):\\n' + r.url);
      } catch (e) { toast('Error: ' + e.message); }
    }
    async function bake(target) {
      toast('Baking immutable snapshot for ' + target + ' (1-4 min)...');
      try {
        const started = await api('/api/bake', { target, async: true });
        const r = await pollJob(started.jobId);
        toast('Snapshot ' + r.snapshot + ' updated (' + r.t3Version + ').');
        load();
      } catch (e) { toast('Error: ' + e.message); }
    }
    async function applySelfUpdate() {
      try {
        toast('Updating Sentinel and restarting...');
        const r = await api('/api/self-update/apply', { force: false });
        if (r.deferred) return toast('Update deferred: ' + (r.reason || 'busy'));
        if (r.updated) toast('Updated ' + (r.fromCommit || '') + ' → ' + (r.toCommit || '') + '. Restarting...');
        else toast('Sentinel is already up to date.');
      } catch (e) { toast('Update failed: ' + e.message); }
    }
    async function startBoatOAuth() {
      try {
        const r = await api('/api/boat/oauth/start', {});
        window.location.href = r.url;
      } catch (e) { toast('Error: ' + e.message); }
    }
    async function setBoatOrg(org) {
      try {
        await api('/api/boat/oauth/org', { org: org || null });
        toast('Updated active Boat organization.');
        load();
      } catch (e) { toast('Error: ' + e.message); }
    }
    async function disconnectBoatOAuth() {
      if (!confirm('Disconnect Sign in with Boat and revoke tokens?')) return;
      try {
        await api('/api/boat/oauth/disconnect', {});
        toast('Disconnected from Boat.');
        load();
      } catch (e) { toast('Error: ' + e.message); }
    }
    (function showOAuthNotice() {
      const p = new URLSearchParams(window.location.search);
      if (p.get('boat_oauth') === 'connected') toast('Connected to Boat via Sign in with Boat (OAuth 2 + PKCE).');
      else if (p.get('boat_oauth_error')) toast('Boat OAuth error: ' + p.get('boat_oauth_error'));
    })();
    boot();
    setInterval(load, 8000);
  </script>
</body>
</html>`;
}
