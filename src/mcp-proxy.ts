import { extractBearer, safeEqual } from "./auth.ts";
import type { McpProxyConfig } from "./config.ts";
import {
  ROBOTS_TXT,
  applySecurityHeaders,
  clientIpFromRequest,
  rateLimitedResponse,
  type AuthRateLimiter,
} from "./security.ts";
import type { StateStore } from "./state.ts";

const STRIP_REQ_HEADERS = new Set([
  "host",
  "connection",
  "keep-alive",
  "transfer-encoding",
  "upgrade",
  "authorization",
  "x-api-key",
]);

const STRIP_RES_HEADERS = new Set([
  "connection",
  "keep-alive",
  "transfer-encoding",
  "content-encoding",
  "content-length",
]);

export interface VmMcpServerEntry {
  name: string;
  url: string;
  headers: Record<string, string>;
}

/**
 * Builds the non-secret MCP manifest uploaded into a running VM (`~/.t3-sentinel/mcp-servers.json`).
 * Every server points at Sentinel's zero-trust MCP proxy with that VM's ephemeral `mcpToken` —
 * real Composio / Klav / SaaS keys never leave the Sentinel host.
 */
export function buildVmMcpServersManifest(cfg: McpProxyConfig, mcpToken: string, baseUrl = `https://${cfg.host}`): VmMcpServerEntry[] {
  return Object.keys(cfg.servers)
    .sort()
    .map((name) => ({
      name,
      url: `${baseUrl}/${encodeURIComponent(name)}`,
      headers: {
        Authorization: `Bearer ${mcpToken}`,
      },
    }));
}

/**
 * Zero-trust per-sandbox upstream MCP proxy (runs on the Sentinel host).
 *
 * Designed for Composio Connect (`https://connect.composio.dev/mcp`), Klav MCP, and any remote
 * Streamable HTTP MCP server:
 * - Boat VMs NEVER receive your Composio `x-consumer-api-key` or SaaS OAuth/API tokens.
 * - Each running VM gets an ephemeral `mcpToken` (`t3mcp_...`) valid ONLY while `phase === "running"`.
 * - Sleeping, parked, or deleted sandboxes immediately get `401 Unauthorized`.
 * - Streams Streamable HTTP & SSE responses directly without buffering.
 */
export class UpstreamMcpProxy {
  constructor(
    private readonly cfg: McpProxyConfig,
    private readonly state: StateStore,
    private readonly rateLimiter?: AuthRateLimiter,
    private readonly fetchImpl: (input: string | URL, init?: RequestInit) => Promise<Response> = (i, init) => fetch(i, init),
  ) {}

  async handle(req: Request): Promise<Response> {
    const url = new URL(req.url);
    if (req.method === "GET" && url.pathname === "/robots.txt") {
      return applySecurityHeaders(new Response(ROBOTS_TXT, { headers: { "content-type": "text/plain; charset=utf-8" } }));
    }

    const ip = clientIpFromRequest(req);
    if (this.rateLimiter) {
      const limit = this.rateLimiter.check("mcp-proxy-auth", ip, 30, 5 * 60_000);
      if (!limit.allowed) return rateLimitedResponse(limit.retryAfterSecs);
    }

    const presentedKey = extractBearer(req.headers) || req.headers.get("x-api-key")?.trim() || null;
    if (!presentedKey) {
      this.rateLimiter?.recordFailure("mcp-proxy-auth", ip, 5 * 60_000);
      return applySecurityHeaders(
        Response.json({ error: "missing_sandbox_mcp_token" }, { status: 401 }),
      );
    }

    const activeSlot = this.state
      .listSlots()
      .find((s) => s.phase === "running" && !!s.mcpToken && safeEqual(s.mcpToken, presentedKey));

    const activeHubSandbox = activeSlot
      ? null
      : this.state
          .listHubSandboxes()
          .find((s) => s.phase === "running" && !!s.mcpToken && safeEqual(s.mcpToken, presentedKey));

    if (!activeSlot && !activeHubSandbox) {
      this.rateLimiter?.recordFailure("mcp-proxy-auth", ip, 5 * 60_000);
      return applySecurityHeaders(
        Response.json({ error: "sandbox_mcp_token_inactive" }, { status: 401 }),
      );
    }
    this.rateLimiter?.recordSuccess("mcp-proxy-auth", ip);

    // Route: /<serverName>[/optional/subpath]
    const segments = url.pathname.replace(/^\/+/, "").split("/");
    const serverName = decodeURIComponent(segments[0] ?? "");
    const targetCfg = serverName ? this.cfg.servers[serverName] : undefined;
    if (!targetCfg) {
      return applySecurityHeaders(
        Response.json({ error: "unknown_mcp_server", server: serverName || null }, { status: 404 }),
      );
    }

    const restPath = segments.slice(1).join("/");
    const upstreamBase = targetCfg.url.replace(/\/+$/, "");
    const targetUrl = `${upstreamBase}${restPath ? `/${restPath}` : ""}${url.search}`;
    const ownerLabel = activeSlot ? `slot ${activeSlot.name}` : `hub sandbox ${activeHubSandbox!.sandboxId}`;

    const headers = new Headers();
    for (const [k, v] of req.headers) {
      if (!STRIP_REQ_HEADERS.has(k.toLowerCase())) {
        headers.set(k, v);
      }
    }
    for (const [k, v] of Object.entries(targetCfg.headers ?? {})) {
      headers.set(k, v);
    }

    try {
      const upstream = await this.fetchImpl(targetUrl, {
        method: req.method,
        headers,
        body: req.method === "GET" || req.method === "HEAD" ? undefined : req.body,
        redirect: "manual",
      });

      const outHeaders = new Headers();
      for (const [k, v] of upstream.headers) {
        if (!STRIP_RES_HEADERS.has(k.toLowerCase())) {
          outHeaders.set(k, v);
        }
      }
      return new Response(upstream.body, {
        status: upstream.status,
        statusText: upstream.statusText,
        headers: outHeaders,
      });
    } catch (err) {
      console.error(`[mcp-proxy] upstream error for ${serverName} (${ownerLabel}):`, err);
      return Response.json(
        { error: "upstream_mcp_unreachable", server: serverName },
        { status: 502 },
      );
    }
  }
}
