import { afterEach, describe, expect, test } from "bun:test";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { BoatOAuthManager } from "./boat-oauth.ts";
import { loadConfig, type SentinelConfig } from "./config.ts";
import { createSentinelServer } from "./index.ts";
import { LifecycleManager, defaultPreviewAllowedHosts } from "./lifecycle.ts";
import { UpstreamMcpProxy, buildVmMcpServersManifest } from "./mcp-proxy.ts";
import { BoatApiProvider } from "./providers/boat-api.ts";
import { BoatProvider } from "./providers/boat.ts";
import { createSandboxProvider } from "./providers/index.ts";
import { asSandboxProvider } from "./providers/types.ts";
import { SelfUpdater } from "./self-update.ts";
import { StateStore } from "./state.ts";
import { buildRemoveSyncedFilesScript, diffSyncDirs, scanSyncDirs } from "./sync-dirs.ts";

const cleanups: Array<() => void> = [];
afterEach(() => {
  while (cleanups.length) cleanups.pop()!();
});

function tempDir(prefix: string): string {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
  return dir;
}

describe("Sign in with Boat (BoatOAuthManager) & BoatApiProvider", () => {
  test("PKCE authorize -> callback -> rotating refresh -> org switch -> disconnect + dynamic capabilities", async () => {
    const dir = tempDir("t3-boat-oauth-");
    let nowMs = Date.parse("2026-11-28T12:00:00.000Z");
    const calls: Array<{ url: string; method: string; body?: string; auth?: string; org?: string }> = [];

    const mockFetch = async (input: string | URL, init?: RequestInit): Promise<Response> => {
      const url = String(input);
      const method = init?.method ?? "GET";
      const body = typeof init?.body === "string" ? init.body : undefined;
      const hdrs = new Headers(init?.headers);
      calls.push({ url, method, body, auth: hdrs.get("authorization") ?? undefined, org: hdrs.get("x-boat-org") ?? undefined });

      if (url.endsWith("/oauth2/token") && body?.includes("grant_type=authorization_code")) {
        expect(body).toContain("code=auth-code-1");
        expect(body).toContain("code_verifier=");
        return Response.json({
          access_token: "boat_access_1",
          refresh_token: "boatrt_1",
          expires_in: 3600,
          // User unticked snapshot.write to test dynamic capability adaptation
          scope: "account.read sandbox.read sandbox.create sandbox.stop sandbox.resume sandbox.delete-own exec file.read file.write host snapshot.read",
        });
      }
      if (url.endsWith("/oauth2/token") && body?.includes("grant_type=refresh_token")) {
        expect(body).toContain("refresh_token=boatrt_1");
        return Response.json({
          access_token: "boat_access_2",
          refresh_token: "boatrt_2",
          expires_in: 3600,
          scope: "account.read sandbox.read sandbox.create sandbox.stop sandbox.resume sandbox.delete-own exec file.read file.write host snapshot.read snapshot.write",
        });
      }
      if (url.endsWith("/oauth2/revoke")) {
        return new Response("", { status: 200 });
      }
      if (url.endsWith("/api/v1/me")) {
        return Response.json({ user: { id: "u_1", email: "omar@example.com", name: "Omar" } });
      }
      if (url.endsWith("/api/v1/orgs")) {
        return Response.json({ orgs: [{ id: "team_1", name: "Decode" }, { id: "team_2", name: "Personal Lab" }] });
      }
      return Response.json({ error: "not_found" }, { status: 404 });
    };

    const oauth = new BoatOAuthManager(
      dir,
      {
        clientId: "boatapp_test",
        clientSecret: "sec_test",
        redirectUri: "https://ctrl.boat.example.com/auth/boat/callback",
      },
      { fetch: mockFetch, now: () => nowMs },
    );

    const { url: authUrl, state } = oauth.createAuthorizeUrl();
    expect(authUrl).toContain("https://boat.dev/api/boat/oauth2/authorize?");
    expect(authUrl).toContain("code_challenge_method=S256");
    expect(authUrl).toContain("sandbox.delete-own");

    const status = await oauth.completeCallback({ code: "auth-code-1", state });
    expect(status.connected).toBe(true);
    expect(status.account?.email).toBe("omar@example.com");
    expect(status.orgs).toHaveLength(2);
    // Stored atomically with 0600 permissions
    expect(statSync(oauth.filePath).mode & 0o777).toBe(0o600);

    const provider = new BoatApiProvider({ oauth, fetch: mockFetch, pollIntervalMs: 1 });
    // User unticked snapshot.write -> snapshots capability is dynamically off
    expect(provider.capabilities.has("pause")).toBe(true);
    expect(provider.capabilities.has("private-preview")).toBe(true);
    expect(provider.capabilities.has("snapshots")).toBe(false);

    // Advance time to trigger rotating refresh token
    nowMs += 3550 * 1000;
    const rotated = await oauth.getValidAccessToken();
    expect(rotated).toBe("boat_access_2");
    expect(provider.capabilities.has("snapshots")).toBe(true);

    // Persisted rotated refresh token survives reload
    const reloaded = new BoatOAuthManager(
      dir,
      { clientId: "boatapp_test", clientSecret: "sec_test", redirectUri: "https://ctrl.boat.example.com/auth/boat/callback" },
      { fetch: mockFetch, now: () => nowMs },
    );
    expect(reloaded.isConnected()).toBe(true);
    reloaded.setActiveOrg("team_1");
    expect(reloaded.getActiveOrg()).toBe("team_1");

    await reloaded.disconnect();
    expect(reloaded.isConnected()).toBe(false);
    expect(existsSync(reloaded.filePath)).toBe(false);
    expect(calls.some((c) => c.url.endsWith("/oauth2/revoke") && c.body?.includes("token=boatrt_2"))).toBe(true);
  });

  test("BoatApiProvider executes full REST lifecycle (create, exec, signed upload/download, private host, snapshots, delete)", async () => {
    const dir = tempDir("t3-boat-api-");
    const uploadStore = new Map<string, Uint8Array>();
    const seen: Array<{ method: string; url: string; headers: Headers; body?: string }> = [];

    const mockFetch = async (input: string | URL, init?: RequestInit): Promise<Response> => {
      const url = String(input);
      const method = init?.method ?? "GET";
      const headers = new Headers(init?.headers);
      const bodyStr = typeof init?.body === "string" ? init.body : undefined;
      seen.push({ method, url, headers, body: bodyStr });

      if (url === "https://boat.dev/api/v1/sandboxes" && method === "POST") {
        expect(headers.get("idempotency-key")).toBeTruthy();
        expect(headers.get("x-boat-org")).toBe("team_abc");
        const parsed = JSON.parse(bodyStr!) as { name: string; type: string; from?: string; ttlSeconds: null };
        expect(parsed).toEqual({ name: "t3s-test", type: "large", ttlSeconds: null, from: "env-app" });
        return Response.json({ ok: true, sandbox: { id: "bx_12345678", name: "t3s-test", state: "provisioning" } }, { status: 202 });
      }
      if (url === "https://boat.dev/api/v1/sandboxes/bx_12345678" && method === "GET") {
        return Response.json({ ok: true, sandbox: { id: "bx_12345678", name: "t3s-test", state: "running" } });
      }
      if (url === "https://boat.dev/api/v1/sandboxes" && method === "GET") {
        return Response.json({ ok: true, sandboxes: [{ id: "bx_12345678", name: "t3s-test", state: "archived", archivedAt: "2026-11-28T00:00:00Z" }] });
      }
      if (url === "https://boat.dev/api/v1/sandboxes/bx_12345678/commands" && method === "POST") {
        return Response.json({ ok: true, success: true, exitCode: 0, stdout: "hello\n", stderr: "" });
      }
      if (url === "https://boat.dev/api/v1/sandboxes/bx_12345678/files/upload-url" && method === "POST") {
        const { path } = JSON.parse(bodyStr!) as { path: string };
        expect(path).toBe("/home/user/.t3-sentinel/test.txt");
        return Response.json({ ok: true, url: "https://signed.boat.test/up/1", method: "PUT", path, expiresAt: "2026-11-28T13:00:00Z" });
      }
      if (url === "https://signed.boat.test/up/1" && method === "PUT") {
        uploadStore.set("file1", new Uint8Array(init?.body as Uint8Array));
        return new Response("", { status: 200 });
      }
      if (url === "https://boat.dev/api/v1/sandboxes/bx_12345678/files/download-url" && method === "POST") {
        return Response.json({ ok: true, url: "https://signed.boat.test/down/1", method: "GET", path: "/home/user/.t3-sentinel/test.txt", expiresAt: "2026-11-28T13:00:00Z" });
      }
      if (url === "https://signed.boat.test/down/1" && method === "GET") {
        return new Response(Buffer.from(uploadStore.get("file1") ?? new Uint8Array()), { status: 200 });
      }
      if (url === "https://boat.dev/api/v1/sandboxes/bx_12345678/host" && method === "POST") {
        return Response.json({ ok: true, port: 3773, url: "https://bx12345678-3773.on.boat.dev?_token=tok_gate" });
      }
      if (url === "https://bx12345678-3773.on.boat.dev?_token=tok_gate" && method === "GET") {
        return new Response("", { status: 302, headers: { "set-cookie": "_port_auth=gate123; Path=/; HttpOnly" } });
      }
      if (url === "https://boat.dev/api/v1/saved-snapshots" && method === "GET") {
        return Response.json({ ok: true, snapshots: [{ name: "base-t3", status: "ready" }, { name: "env-app", status: "saving" }] });
      }
      if (url === "https://boat.dev/api/v1/saved-snapshots" && method === "POST") {
        return Response.json({ ok: true, status: "saving", snapshot: { name: "env-app", status: "saving" } }, { status: 202 });
      }
      if (url === "https://boat.dev/api/v1/saved-snapshots/env-app" && method === "GET") {
        return Response.json({ ok: true, snapshot: { name: "env-app", status: "ready" } });
      }
      if (url === "https://boat.dev/api/v1/sandboxes/bx_12345678/resume" && method === "POST") {
        return Response.json({ ok: false, code: "snapshot_data_expired", message: "expired" }, { status: 409 });
      }
      if (url === "https://boat.dev/api/v1/sandboxes/bx_12345678" && method === "DELETE") {
        expect(headers.get("x-ascii-confirm-delete")).toBe("bx_12345678");
        return Response.json({ ok: true, operation: { status: "completed" } });
      }
      return Response.json({ error: "unexpected", url, method }, { status: 500 });
    };

    const provider = new BoatApiProvider({ apiKey: "boat_secret", org: "team_abc", fetch: mockFetch, pollIntervalMs: 1 });
    const id = await provider.create({ name: "t3s-test", size: "large", fromSnapshot: "env-app" });
    expect(id).toBe("bx_12345678");

    // `archived` maps to Sentinel's `stopped`
    const listed = await provider.list();
    expect(listed[0].state).toBe("stopped");

    expect((await provider.execOk(id, "echo hello")).trim()).toBe("hello");

    const srcFile = join(dir, "in.txt");
    const dstFile = join(dir, "out.txt");
    writeFileSync(srcFile, "skill-payload-123");
    await provider.upload(id, srcFile, "~/.t3-sentinel/test.txt");
    await provider.download(id, "~/.t3-sentinel/test.txt", dstFile);
    expect(readFileSync(dstFile, "utf8")).toBe("skill-payload-123");

    const ep = await provider.exposePort(id, 3773, { visibility: "private" });
    expect(ep).toEqual({ url: "https://bx12345678-3773.on.boat.dev", headers: { cookie: "_port_auth=gate123" } });

    expect(await provider.listSnapshots()).toEqual(["base-t3"]);
    await provider.saveSnapshot(id, "env-app");
    expect(await provider.resume(id, "large")).toBe("data_expired");
    await provider.delete(id);
  });

  test("ControlPlane exposes Sign in with Boat start, callback, status, org switch, and disconnect", async () => {
    const dir = tempDir("t3-ctrl-oauth-");
    const oauth = new BoatOAuthManager(
      dir,
      { clientId: "boatapp_demo", clientSecret: "sec_demo", redirectUri: "http://127.0.0.1/auth/boat/callback" },
      {
        fetch: async (input) => {
          const url = String(input);
          if (url.endsWith("/oauth2/token")) {
            return Response.json({ access_token: "boat_tok", refresh_token: "boatrt_tok", expires_in: 3600, scope: "account.read sandbox.read" });
          }
          if (url.endsWith("/me")) return Response.json({ user: { email: "demo@boat.dev" } });
          if (url.endsWith("/orgs")) return Response.json({ orgs: [{ id: "team_1", name: "Boat Demo" }] });
          return new Response("", { status: 200 });
        },
      },
    );
    const cfg: SentinelConfig = {
      domain: "boat.example.com",
      controlHost: "ctrl.boat.example.com",
      listenHost: "127.0.0.1",
      listenPort: 0,
      stateDir: dir,
      controlSecret: "ctrl-secret-123456",
      t3: { version: "0.1.14", channel: "nightly", autoUpdateOnWake: false },
      boat: {
        defaultSize: "large",
        baseSnapshot: "base-t3",
        sleepAfterSecs: 600,
        archiveGraceSecs: 20,
        deleteWhen: "archived-or-settled",
        archiveAction: "delete",
        settleAction: "park",
        reaperIntervalSecs: 300,
        maxSleepingHours: 0,
        sandboxPrefix: "t3s-",
        injectFiles: [],
      },
      provider: { type: "boat-api", clientId: "boatapp_demo" },
      hub: { host: "boat.boat.example.com", label: "Boat", maxSandboxes: 5, preview: { mode: "desktop-proxy" } },
      wakePolicy: "manual",
      slots: [],
      projects: {},
    };
    expect(defaultPreviewAllowedHosts(cfg)).toBe(".on.boat.dev");

    const handle = createSentinelServer(cfg, new BoatApiProvider({ oauth }), { startBackgroundLoops: false, boatOAuth: oauth });
    cleanups.push(() => handle.stop());
    const base = `http://127.0.0.1:${handle.server.port}`;
    const authHeaders = { host: cfg.controlHost, authorization: `Bearer ${cfg.controlSecret}`, "content-type": "application/json" };

    const startRes = await fetch(`${base}/api/boat/oauth/start`, { method: "POST", headers: authHeaders, body: "{}" });
    const started = (await startRes.json()) as { ok: boolean; url: string; state: string };
    expect(started.ok).toBe(true);
    expect(started.url).toContain("client_id=boatapp_demo");

    const cbRes = await fetch(`${base}/auth/boat/callback?code=c123&state=${encodeURIComponent(started.state)}`, {
      headers: { host: cfg.controlHost },
      redirect: "manual",
    });
    expect(cbRes.status).toBe(302);
    expect(cbRes.headers.get("location")).toContain("boat_oauth=connected");

    const statusRes = await fetch(`${base}/api/boat/oauth/status`, { headers: authHeaders });
    const status = (await statusRes.json()) as { connected: boolean; account: { email: string }; activeOrg: string };
    expect(status.connected).toBe(true);
    expect(status.account.email).toBe("demo@boat.dev");
    expect(status.activeOrg).toBe("team_1");

    const discRes = await fetch(`${base}/api/boat/oauth/disconnect`, { method: "POST", headers: authHeaders, body: "{}" });
    expect(((await discRes.json()) as { boatOAuth: { connected: boolean } }).boatOAuth.connected).toBe(false);
  });
});

describe("Content-hashed skills sync (syncDirs)", () => {
  test("uploads 0 bytes when unchanged against baked manifest, and only delta + deletes when skills change", () => {
    const dir = tempDir("t3-skills-");
    const skillsDir = join(dir, "skills");
    mkdirSync(join(skillsDir, "deploy"), { recursive: true });
    mkdirSync(join(skillsDir, "review"), { recursive: true });
    writeFileSync(join(skillsDir, "deploy", "SKILL.md"), "# deploy v1");
    writeFileSync(join(skillsDir, "review", "SKILL.md"), "# review v1");

    const dirs = [{ from: skillsDir, to: "~/.claude/skills" }];
    const baked = scanSyncDirs(dirs);
    expect(baked.entries.size).toBe(2);
    expect(baked.manifest.rootHash).toHaveLength(64);

    // Identical content -> unchanged, 0 bytes to upload
    const same = diffSyncDirs(scanSyncDirs(dirs), baked.manifest);
    expect(same.unchanged).toBe(true);
    expect(same.changed).toHaveLength(0);
    expect(same.removed).toHaveLength(0);

    // Modify one skill, delete another, add a new one -> only delta is returned
    writeFileSync(join(skillsDir, "deploy", "SKILL.md"), "# deploy v2");
    rmSync(join(skillsDir, "review", "SKILL.md"));
    mkdirSync(join(skillsDir, "composio"), { recursive: true });
    writeFileSync(join(skillsDir, "composio", "SKILL.md"), "# composio");

    const delta = diffSyncDirs(scanSyncDirs(dirs), baked.manifest);
    expect(delta.unchanged).toBe(false);
    expect(delta.changed.map((f) => f.dest).sort()).toEqual([
      "~/.claude/skills/composio/SKILL.md",
      "~/.claude/skills/deploy/SKILL.md",
    ]);
    expect(delta.removed).toEqual(["~/.claude/skills/review/SKILL.md"]);
    expect(buildRemoveSyncedFilesScript(delta.removed)).toBe(`rm -f "$HOME"/'` + `.claude/skills/review/SKILL.md'`);
  });
});

describe("Zero-trust UpstreamMcpProxy (Composio / Klav / Streamable HTTP MCP)", () => {
  test("forwards only for running sandboxes with valid ephemeral token, strips VM token, and injects real upstream headers", async () => {
    const dir = tempDir("t3-mcp-proxy-");
    const cfg: SentinelConfig = {
      domain: "boat.example.com",
      controlHost: "ctrl.boat.example.com",
      listenHost: "127.0.0.1",
      listenPort: 0,
      stateDir: dir,
      controlSecret: "ctrl-secret-123456",
      t3: { version: "0.1.14", channel: "nightly", autoUpdateOnWake: false },
      boat: {
        defaultSize: "large",
        baseSnapshot: "base-t3",
        sleepAfterSecs: 600,
        archiveGraceSecs: 20,
        deleteWhen: "archived-or-settled",
        archiveAction: "delete",
        settleAction: "park",
        reaperIntervalSecs: 300,
        maxSleepingHours: 0,
        sandboxPrefix: "t3s-",
        injectFiles: [],
      },
      mcpProxy: {
        host: "boat-mcp.boat.example.com",
        servers: {
          composio: {
            url: "https://connect.composio.dev/mcp",
            headers: { "x-consumer-api-key": "ck_real_secret_key" },
          },
        },
      },
      hub: { host: "boat.boat.example.com", label: "Boat", maxSandboxes: 5 },
      wakePolicy: "manual",
      slots: [],
      projects: {},
    };
    const state = new StateStore(dir, cfg);
    state.ensureHub("Boat", []);
    state.setHubSandbox({
      sandboxId: "bx_live1234",
      project: "my-app",
      hubProjectId: "p1",
      vmProjectId: "vp1",
      snapshot: "env-my-app",
      size: "large",
      upstreamUrl: "https://vm.test",
      upstreamToken: "up",
      watchdogSecret: "wd",
      llmToken: null,
      mcpToken: "t3mcp_ephemeral_token",
      klavAgentName: null,
      threadIds: ["t1"],
      worktreePaths: [],
      phase: "running",
      createdAt: new Date().toISOString(),
      lastActiveAt: new Date().toISOString(),
      lastHeartbeatAt: null,
      sleepingSince: null,
    });

    // Manifest handed to the VM holds ONLY the proxy URL + ephemeral token, never ck_real_secret_key
    const manifest = buildVmMcpServersManifest(cfg.mcpProxy!, "t3mcp_ephemeral_token");
    expect(manifest).toEqual([
      {
        name: "composio",
        url: "https://boat-mcp.boat.example.com/composio",
        headers: { Authorization: "Bearer t3mcp_ephemeral_token" },
      },
    ]);

    let forwardedHeaders: Headers | null = null;
    let forwardedUrl = "";
    const proxy = new UpstreamMcpProxy(cfg.mcpProxy!, state, undefined, async (input, init) => {
      forwardedUrl = String(input);
      forwardedHeaders = new Headers(init?.headers);
      return Response.json({ jsonrpc: "2.0", id: 1, result: { tools: ["github_create_issue"] } });
    });

    // Missing or wrong token -> 401
    const unauth = await proxy.handle(new Request("https://boat-mcp.boat.example.com/composio", { method: "POST" }));
    expect(unauth.status).toBe(401);

    // Valid active sandbox token -> forwards to Composio with real key injected & ephemeral token stripped
    const ok = await proxy.handle(
      new Request("https://boat-mcp.boat.example.com/composio", {
        method: "POST",
        headers: { authorization: "Bearer t3mcp_ephemeral_token", "content-type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
      }),
    );
    expect(ok.status).toBe(200);
    expect(forwardedUrl).toBe("https://connect.composio.dev/mcp");
    expect(forwardedHeaders!.get("x-consumer-api-key")).toBe("ck_real_secret_key");
    expect(forwardedHeaders!.get("authorization")).toBeNull();

    // Unknown server -> 404
    const notFound = await proxy.handle(
      new Request("https://boat-mcp.boat.example.com/unknown", {
        method: "POST",
        headers: { authorization: "Bearer t3mcp_ephemeral_token" },
      }),
    );
    expect(notFound.status).toBe(404);

    // Sleeping sandbox -> token immediately stops working (401)
    state.updateHubSandbox("bx_live1234", (s) => {
      s.phase = "sleeping";
    });
    const asleep = await proxy.handle(
      new Request("https://boat-mcp.boat.example.com/composio", {
        method: "POST",
        headers: { authorization: "Bearer t3mcp_ephemeral_token" },
      }),
    );
    expect(asleep.status).toBe(401);
  });

  test("loadConfig parses provider.type=boat-api, boat.syncDirs, and mcpProxy", () => {
    const dir = tempDir("t3-cfg-new-");
    const yamlPath = join(dir, "sentinel.yaml");
    writeFileSync(
      yamlPath,
      `
domain: example.com
controlSecret: test-secret-123456
provider:
  type: boat-api
  clientId: boatapp_123
  org: team_abc
boat:
  syncDirs:
    - from: ${dir}/skills
      to: ~/.claude/skills
mcpProxy:
  host: boat-mcp.example.com
  servers:
    composio:
      url: https://connect.composio.dev/mcp
      headers:
        x-consumer-api-key: ck_test_123
hub:
  host: boat.example.com
  label: Boat
`,
    );
    const loaded = loadConfig(yamlPath);
    expect(loaded.provider).toMatchObject({ type: "boat-api", clientId: "boatapp_123", org: "team_abc" });
    expect(loaded.boat.syncDirs).toEqual([{ from: join(dir, "skills"), to: "~/.claude/skills" }]);
    expect(loaded.mcpProxy?.host).toBe("boat-mcp.example.com");
    expect(loaded.mcpProxy?.servers.composio.headers?.["x-consumer-api-key"]).toBe("ck_test_123");
  });
});

describe("DashboardAuth (Better Auth + bun:sqlite)", () => {
  function extractCookieHeader(res: Response): string {
    const raw = typeof res.headers.getSetCookie === "function" ? res.headers.getSetCookie() : [];
    const fallback = res.headers.get("set-cookie");
    const list = raw.length > 0 ? raw : fallback ? [fallback] : [];
    return list
      .map((c) => c.split(";")[0]?.trim())
      .filter(Boolean)
      .join("; ");
  }

  test("email sign-up -> HttpOnly cookie unlocks /api/status -> single-owner lock -> Boat PKCE social URL -> sign-out", async () => {
    const dir = tempDir("t3-better-auth-");
    const yamlPath = join(dir, "sentinel.yaml");
    writeFileSync(
      yamlPath,
      `
domain: example.com
controlHost: t3.example.com
controlSecret: test-control-secret-1234567890
listenHost: 127.0.0.1
listenPort: 0
stateDir: ${dir}
provider:
  type: boat-api
  clientId: boatapp_dashboard_test
  scopes:
    - account.read
    - sandbox.read
security:
  dashboardAuth:
    enabled: true
    baseUrl: http://127.0.0.1
hub:
  host: boat.example.com
  label: Boat
`,
    );
    const cfg = loadConfig(yamlPath);
    const handle = createSentinelServer(cfg, undefined, { startBackgroundLoops: false });
    cleanups.push(() => handle.stop());
    const base = `http://127.0.0.1:${handle.server.port}`;
    const hostHdr = { host: cfg.controlHost };

    // 1. Public auth status shows Better Auth + Boat OAuth ready, no owner yet
    const preStatus = (await (await fetch(`${base}/api/dashboard-auth`, { headers: hostHdr })).json()) as {
      enabled: boolean;
      boatOAuthEnabled: boolean;
      hasOwner: boolean;
      user: unknown;
    };
    expect(preStatus).toMatchObject({
      enabled: true,
      boatOAuthEnabled: true,
      hasOwner: false,
      user: null,
    });

    // 2. Unauthenticated /api/status -> 401
    expect((await fetch(`${base}/api/status`, { headers: hostHdr })).status).toBe(401);

    // 3. First user creates owner account -> gets t3_sentinel session cookie
    const signUpRes = await fetch(`${base}/api/auth/sign-up/email`, {
      method: "POST",
      headers: { ...hostHdr, "content-type": "application/json", origin: base },
      body: JSON.stringify({
        name: "Owner",
        email: "owner@example.com",
        password: "super-secure-password-123",
      }),
    });
    expect(signUpRes.status).toBe(200);
    const cookie = extractCookieHeader(signUpRes);
    expect(cookie).toContain("t3_sentinel");

    // 4. Session cookie alone authorizes /api/status (no Bearer header needed)
    const statusWithCookie = await fetch(`${base}/api/status`, {
      headers: { ...hostHdr, cookie },
    });
    expect(statusWithCookie.status).toBe(200);

    // 5. /api/dashboard-auth now reports signed-in owner
    const postStatus = (await (await fetch(`${base}/api/dashboard-auth`, { headers: { ...hostHdr, cookie } })).json()) as {
      hasOwner: boolean;
      user: { email: string; name: string } | null;
    };
    expect(postStatus.hasOwner).toBe(true);
    expect(postStatus.user?.email).toBe("owner@example.com");

    // 6. Second user sign-up is blocked by the single-owner lock
    const secondSignUp = await fetch(`${base}/api/auth/sign-up/email`, {
      method: "POST",
      headers: { ...hostHdr, "content-type": "application/json", origin: base },
      body: JSON.stringify({
        name: "Intruder",
        email: "intruder@example.com",
        password: "another-password-123",
      }),
    });
    expect(secondSignUp.status).toBeGreaterThanOrEqual(400);

    // 7. Sign in with Boat via Better Auth genericOAuth returns PKCE authorize URL
    const boatSocialRes = await fetch(`${base}/api/auth/sign-in/social`, {
      method: "POST",
      headers: { ...hostHdr, "content-type": "application/json", origin: base },
      body: JSON.stringify({ provider: "boat", callbackURL: "/" }),
    });
    expect(boatSocialRes.status).toBe(200);
    const boatSocial = (await boatSocialRes.json()) as { url?: string; redirect?: boolean };
    expect(boatSocial.url).toContain("https://boat.dev/api/boat/oauth2/authorize");
    expect(boatSocial.url).toContain("client_id=boatapp_dashboard_test");
    expect(boatSocial.url).toContain("code_challenge_method=S256");
    expect(boatSocial.url).toContain(encodeURIComponent("/api/auth/callback/boat"));

    // 8. Sign out invalidates the session cookie
    const signOutRes = await fetch(`${base}/api/auth/sign-out`, {
      method: "POST",
      headers: { ...hostHdr, "content-type": "application/json", origin: base, cookie },
      body: JSON.stringify({}),
    });
    expect(signOutRes.status).toBe(200);
    const afterSignOut = await fetch(`${base}/api/status`, { headers: { ...hostHdr, cookie } });
    expect(afterSignOut.status).toBe(401);

    // 9. Owner can sign back in with email + password
    const signInRes = await fetch(`${base}/api/auth/sign-in/email`, {
      method: "POST",
      headers: { ...hostHdr, "content-type": "application/json", origin: base },
      body: JSON.stringify({
        email: "owner@example.com",
        password: "super-secure-password-123",
      }),
    });
    expect(signInRes.status).toBe(200);
    const freshCookie = extractCookieHeader(signInRes);
    expect((await fetch(`${base}/api/status`, { headers: { ...hostHdr, cookie: freshCookie } })).status).toBe(200);
  });

  test("allowedEmails restricts registration and loadConfig parses security.dashboardAuth", async () => {
    const dir = tempDir("t3-better-auth-allow-");
    const yamlPath = join(dir, "sentinel.yaml");
    writeFileSync(
      yamlPath,
      `
domain: example.com
controlSecret: test-secret-123456
stateDir: ${dir}
listenPort: 0
security:
  dashboardAuth:
    enabled: true
    allowedEmails:
      - allowed@example.com
    allowSignUp: false
    baseUrl: http://127.0.0.1
hub:
  host: boat.example.com
  label: Boat
`,
    );
    const loaded = loadConfig(yamlPath);
    expect(loaded.security?.dashboardAuth).toMatchObject({
      enabled: true,
      allowedEmails: ["allowed@example.com"],
      allowSignUp: false,
      baseUrl: "http://127.0.0.1",
    });

    const handle = createSentinelServer(loaded, undefined, { startBackgroundLoops: false });
    cleanups.push(() => handle.stop());
    const base = `http://127.0.0.1:${handle.server.port}`;
    const hostHdr = { host: loaded.controlHost };

    // Disallowed email is rejected even when no owner exists yet
    const blocked = await fetch(`${base}/api/auth/sign-up/email`, {
      method: "POST",
      headers: { ...hostHdr, "content-type": "application/json", origin: base },
      body: JSON.stringify({
        name: "Wrong User",
        email: "wrong@example.com",
        password: "password-123456",
      }),
    });
    expect(blocked.status).toBeGreaterThanOrEqual(400);

    // Allowlisted email succeeds
    const allowed = await fetch(`${base}/api/auth/sign-up/email`, {
      method: "POST",
      headers: { ...hostHdr, "content-type": "application/json", origin: base },
      body: JSON.stringify({
        name: "Allowed User",
        email: "allowed@example.com",
        password: "password-123456",
      }),
    });
    expect(allowed.status).toBe(200);
  });
});

describe("Hub auto-archive for old sleeping chats", () => {
  test("autoArchiveSleepingSandboxes archives stale unpinned sleeping VMs and skips pinned, fresh, parked, and running VMs", async () => {
    const dir = tempDir("t3-auto-archive-");
    const yamlPath = join(dir, "sentinel.yaml");
    writeFileSync(
      yamlPath,
      `
domain: example.com
controlSecret: test-secret-123456
stateDir: ${dir}
listenPort: 0
hub:
  host: boat.example.com
  label: Boat
  maxSandboxes: 3
  autoArchiveAfterHours: 24
  autoArchiveOnLimit: true
`,
    );
    const cfg = loadConfig(yamlPath);
    expect(cfg.hub?.autoArchiveAfterHours).toBe(24);
    expect(cfg.hub?.autoArchiveOnLimit).toBe(true);

    const deleted: string[] = [];
    const liveIds = new Map<string, "running" | "stopped">();
    const fakeProvider = asSandboxProvider({
      name: "boat-fake",
      capabilities: new Set(["pause"] as const),
      create: async () => "sb_new",
      list: async () =>
        Array.from(liveIds.entries()).map(([id, state]) => ({
          id,
          name: `t3s-hub-${id}`,
          state,
        })),
      info: async (id) => ({ id, name: `t3s-hub-${id}`, state: liveIds.get(id) ?? "stopped" }),
      exec: async () => ({ exitCode: 0, stdout: "", stderr: "" }),
      execOk: async () => "",
      upload: async () => {},
      download: async () => {},
      exposePort: async () => ({ url: "https://example.invalid" }),
      pause: async () => {},
      resume: async () => "resumed",
      delete: async (id) => {
        deleted.push(id);
        liveIds.delete(id);
      },
    });

    const handle = createSentinelServer(cfg, fakeProvider, { startBackgroundLoops: false });
    cleanups.push(() => handle.stop());
    const hub = handle.hub!;
    const now = Date.parse("2026-11-28T20:00:00.000Z");

    const addSb = (
      id: string,
      opts: { phase: "running" | "sleeping"; sleepingSince?: string; parkedAt?: string | null; threadId: string; pinned?: boolean },
    ) => {
      liveIds.set(id, opts.phase === "running" ? "running" : "stopped");
      handle.state.setHubSandbox({
        sandboxId: id,
        project: "app",
        hubProjectId: "proj-1",
        vmProjectId: "vm-proj-1",
        snapshot: "base-t3",
        size: "large",
        upstreamUrl: "https://example.invalid",
        upstreamToken: "tok",
        watchdogSecret: "wd",
        llmToken: null,
        klavAgentName: null,
        phase: opts.phase,
        threadIds: [opts.threadId],
        worktreePaths: [],
        createdAt: opts.sleepingSince ?? "2026-11-28T19:00:00.000Z",
        lastActiveAt: opts.sleepingSince ?? "2026-11-28T19:00:00.000Z",
        lastHeartbeatAt: null,
        sleepingSince: opts.sleepingSince ?? null,
        ...(opts.parkedAt !== undefined ? { parkedAt: opts.parkedAt } : {}),
      });
      // Register shell row (including pinnedAt if pinned) so isPinnedSandbox & openTopLevelThreads see it
      const shells = (hub as unknown as { threadShells: Map<string, Record<string, unknown>> }).threadShells;
      shells.set(opts.threadId, {
        id: opts.threadId,
        projectId: "proj-1",
        archivedAt: null,
        deletedAt: null,
        pinnedAt: opts.pinned ? "2026-11-26T00:00:00.000Z" : null,
      });
    };

    // 1. Old unpinned sleeping (30h ago) -> SHOULD archive
    addSb("sb_old", { phase: "sleeping", sleepingSince: "2026-11-27T14:00:00.000Z", threadId: "t_old" });
    // 2. Old PINNED sleeping (36h ago) -> MUST NOT archive
    addSb("sb_pinned", { phase: "sleeping", sleepingSince: "2026-11-27T08:00:00.000Z", threadId: "t_pinned", pinned: true });
    // 3. Recent sleeping (6h ago) -> MUST NOT archive by TTL
    addSb("sb_recent", { phase: "sleeping", sleepingSince: "2026-11-28T14:00:00.000Z", threadId: "t_recent" });
    // 4. Parked old (40h ago) -> handled by parked TTL, NOT idle auto-archive
    addSb("sb_parked", { phase: "sleeping", sleepingSince: "2026-11-27T04:00:00.000Z", parkedAt: "2026-11-27T04:00:00.000Z", threadId: "t_parked" });
    // 5. Running -> MUST NOT archive
    addSb("sb_running", { phase: "running", threadId: "t_running" });

    const count = await hub.autoArchiveSleepingSandboxes(now);
    expect(count).toBe(1);
    expect(deleted).toEqual(["sb_old"]);
    expect(handle.state.getHubSandbox("sb_old")).toBeUndefined();
    expect(handle.state.getHubSandbox("sb_pinned")).toBeDefined();
    expect(handle.state.getHubSandbox("sb_recent")).toBeDefined();
    expect(handle.state.getHubSandbox("sb_parked")).toBeDefined();
    expect(handle.state.getHubSandbox("sb_running")).toBeDefined();

    // Now we are at 3/3 active sandboxes (sb_pinned + sb_recent + sb_running; sb_parked doesn't count).
    // With autoArchiveOnLimit=true, ensureHubCapacityForLaunch() should archive sb_recent (only unpinned sleeping) and return null!
    const limitErr1 = await hub.ensureHubCapacityForLaunch();
    expect(limitErr1).toBeNull();
    expect(deleted).toEqual(["sb_old", "sb_recent"]);
    expect(handle.state.getHubSandbox("sb_recent")).toBeUndefined();

    // Add another running sandbox to fill back up to 3/3 with ONLY pinned + running sandboxes
    addSb("sb_running2", { phase: "running", threadId: "t_running2" });
    // Now 3/3 are sb_pinned (pinned), sb_running (running), sb_running2 (running): none may be evicted!
    const limitErr2 = await hub.ensureHubCapacityForLaunch();
    expect(limitErr2).toContain("Hub sandbox limit reached (3/3)");
  });
});

describe("Sentinel automatic self-update (SelfUpdater)", () => {
  test("detects fast-forward update on clean main, defers when busy, pulls + installs deps when lockfile changes, and triggers restart", async () => {
    const cmds: string[] = [];
    let busy: string | null = "1 active bake(s)";
    let restarted = false;
    let pulled = false;

    const updater = new SelfUpdater(
      { enabled: true, autoApply: true, branch: "main", checkIntervalMinutes: 30 },
      {
        repoDir: "/tmp/fake-repo",
        restartDelayMs: 5,
        isBusy: () => busy,
        onRestart: () => {
          restarted = true;
        },
        runCmd: async (cmd) => {
          const line = cmd.join(" ");
          cmds.push(line);
          if (line === "git rev-parse --is-inside-work-tree") return { exitCode: 0, stdout: "true\n", stderr: "" };
          if (line === "git rev-parse --abbrev-ref HEAD") return { exitCode: 0, stdout: "main\n", stderr: "" };
          if (line === "git rev-parse --short HEAD") return { exitCode: 0, stdout: pulled ? "def5678\n" : "abc1234\n", stderr: "" };
          if (line === "git status --porcelain --untracked-files=no") return { exitCode: 0, stdout: "", stderr: "" };
          if (line === "git fetch --quiet origin main") return { exitCode: 0, stdout: "", stderr: "" };
          if (line === "git rev-parse --short origin/main") return { exitCode: 0, stdout: "def5678\n", stderr: "" };
          if (line === "git rev-list --count HEAD..origin/main") return { exitCode: 0, stdout: pulled ? "0\n" : "2\n", stderr: "" };
          if (line === "git merge-base --is-ancestor HEAD origin/main") return { exitCode: 0, stdout: "", stderr: "" };
          if (line === "git diff --name-only HEAD..origin/main") return { exitCode: 0, stdout: "package.json\nsrc/hub.ts\n", stderr: "" };
          if (line === "git pull --ff-only origin main") {
            pulled = true;
            return { exitCode: 0, stdout: "Updating abc1234..def5678\n", stderr: "" };
          }
          if (cmd[1] === "install" && cmd[2] === "--frozen-lockfile") return { exitCode: 0, stdout: "installed\n", stderr: "" };
          return { exitCode: 1, stdout: "", stderr: `unexpected cmd: ${line}` };
        },
      },
    );

    // 1. Busy -> deferred safely without pulling
    const deferred = await updater.apply();
    expect(deferred).toMatchObject({ ok: true, updated: false, deferred: true, fromCommit: "abc1234", toCommit: "def5678" });
    expect(pulled).toBe(false);
    expect(restarted).toBe(false);

    // 2. Idle -> pulls, installs deps because package.json changed, and schedules restart
    busy = null;
    const applied = await updater.apply();
    expect(applied).toMatchObject({ ok: true, updated: true, fromCommit: "abc1234", toCommit: "def5678", restarting: true });
    expect(cmds.some((c) => c.includes("install --frozen-lockfile"))).toBe(true);
    await Bun.sleep(25);
    expect(restarted).toBe(true);
  });

  test("refuses auto-update on non-main branch or dirty worktree", async () => {
    const updater = new SelfUpdater(
      { enabled: true, autoApply: true, branch: "main" },
      {
        repoDir: "/tmp/fake-repo",
        runCmd: async (cmd) => {
          const line = cmd.join(" ");
          if (line === "git rev-parse --is-inside-work-tree") return { exitCode: 0, stdout: "true\n", stderr: "" };
          if (line === "git rev-parse --abbrev-ref HEAD") return { exitCode: 0, stdout: "feat/wip\n", stderr: "" };
          if (line === "git rev-parse --short HEAD") return { exitCode: 0, stdout: "abc1234\n", stderr: "" };
          if (line === "git status --porcelain --untracked-files=no") return { exitCode: 0, stdout: "", stderr: "" };
          return { exitCode: 0, stdout: "", stderr: "" };
        },
      },
    );
    const status = await updater.check();
    expect(status.eligible).toBe(false);
    expect(status.ineligibleReason).toContain("feat/wip");
    const res = await updater.apply();
    expect(res.ok).toBe(false);
  });

  test("ignores untracked files but still refuses tracked local changes", async () => {
    let porcelain = "";
    const statusCmds: string[] = [];
    const updater = new SelfUpdater(
      { enabled: true, autoApply: true, branch: "main" },
      {
        repoDir: "/tmp/fake-repo",
        runCmd: async (cmd) => {
          const line = cmd.join(" ");
          if (line === "git rev-parse --is-inside-work-tree") return { exitCode: 0, stdout: "true\n", stderr: "" };
          if (line === "git rev-parse --abbrev-ref HEAD") return { exitCode: 0, stdout: "main\n", stderr: "" };
          if (line === "git rev-parse --short HEAD") return { exitCode: 0, stdout: "abc1234\n", stderr: "" };
          if (line.startsWith("git status")) {
            statusCmds.push(line);
            return { exitCode: 0, stdout: porcelain, stderr: "" };
          }
          if (line === "git rev-list --count HEAD..origin/main") return { exitCode: 0, stdout: "0\n", stderr: "" };
          return { exitCode: 0, stdout: "", stderr: "" };
        },
      },
    );
    // git filters untracked files (e.g. sentinel.yaml.bak-*) out of the porcelain output itself
    expect((await updater.check()).eligible).toBe(true);
    expect(statusCmds).toEqual(["git status --porcelain --untracked-files=no"]);

    porcelain = " M src/hub.ts\n";
    const dirty = await updater.check();
    expect(dirty.eligible).toBe(false);
    expect(dirty.ineligibleReason).toContain("uncommitted");
  });
});

describe("BoatApiProvider delete of VMs created outside this app (403 api_key_action_forbidden)", () => {
  const ID = "bx_legacy01";
  const SB = `https://boat.dev/api/v1/sandboxes/${ID}`;

  function setup(opts: {
    deleteResponse: () => Response;
    state?: string;
    stopFails?: boolean;
    cli?: "ok" | "fails" | "none";
  }) {
    const calls: string[] = [];
    const mockFetch = async (input: string | URL, init?: RequestInit): Promise<Response> => {
      const url = String(input);
      const method = init?.method ?? "GET";
      if (url === SB && method === "DELETE") {
        calls.push("api-delete");
        return opts.deleteResponse();
      }
      if (url === SB && method === "GET") {
        calls.push("info");
        return Response.json({ ok: true, sandbox: { id: ID, name: "t3s-legacy", state: opts.state ?? "running" } });
      }
      if (url === `${SB}/stop` && method === "POST") {
        calls.push("stop");
        if (opts.stopFails) return Response.json({ code: "api_key_action_forbidden", message: "nope" }, { status: 403 });
        return Response.json({ ok: true });
      }
      return Response.json({ error: "unexpected", url, method }, { status: 500 });
    };
    const cliFallback =
      opts.cli === "none" || opts.cli === undefined
        ? undefined
        : {
            delete: async (id: string) => {
              calls.push(`cli-delete:${id}`);
              if (opts.cli === "fails") throw new Error("boat delete exited 1");
            },
          };
    const provider = new BoatApiProvider({ apiKey: "boat_secret", fetch: mockFetch, pollIntervalMs: 1, cliFallback });
    return { provider, calls };
  }

  const forbidden = () =>
    Response.json(
      { code: "api_key_action_forbidden", message: "This API key can delete only the sandboxes it created." },
      { status: 403 },
    );

  test("403 forbidden + CLI available: stops through the API, then deletes with the CLI", async () => {
    const { provider, calls } = setup({ deleteResponse: forbidden, cli: "ok" });
    await provider.delete(ID);
    expect(calls).toEqual(["api-delete", "info", "stop", `cli-delete:${ID}`]);
  });

  test("403 forbidden on an already stopped VM: skips the stop", async () => {
    const { provider, calls } = setup({ deleteResponse: forbidden, state: "archived", cli: "ok" });
    await provider.delete(ID);
    expect(calls).toEqual(["api-delete", "info", `cli-delete:${ID}`]);
  });

  test("403 forbidden + no CLI: stops, then throws the original error", async () => {
    const { provider, calls } = setup({ deleteResponse: forbidden, cli: "none" });
    await expect(provider.delete(ID)).rejects.toThrow(
      `Boat API DELETE /sandboxes/${ID} failed (403 api_key_action_forbidden): This API key can delete only the sandboxes it created.`,
    );
    expect(calls).toEqual(["api-delete", "info", "stop"]);
  });

  test("403 forbidden + stop fails: the CLI delete is still attempted", async () => {
    const { provider, calls } = setup({ deleteResponse: forbidden, stopFails: true, cli: "ok" });
    await provider.delete(ID);
    expect(calls).toEqual(["api-delete", "info", "stop", `cli-delete:${ID}`]);
  });

  test("403 forbidden + CLI delete fails: throws with both errors", async () => {
    const { provider, calls } = setup({ deleteResponse: forbidden, cli: "fails" });
    await expect(provider.delete(ID)).rejects.toThrow(/403 api_key_action_forbidden.*Boat CLI delete fallback also failed.*exited 1/);
    expect(calls).toEqual(["api-delete", "info", "stop", `cli-delete:${ID}`]);
  });

  test("404 is still treated as already deleted", async () => {
    const { provider, calls } = setup({ deleteResponse: () => Response.json({ code: "not_found" }, { status: 404 }), cli: "ok" });
    await provider.delete(ID);
    expect(calls).toEqual(["api-delete"]);
  });

  test("other errors (403 with another code, 409, 500) throw as before without stop or CLI calls", async () => {
    const cases: Array<[() => Response, string]> = [
      [
        () => Response.json({ code: "insufficient_scope", message: "missing sandbox.delete" }, { status: 403 }),
        `Boat API DELETE /sandboxes/${ID} failed (403 insufficient_scope): missing sandbox.delete`,
      ],
      [
        () => Response.json({ error: { code: "conflict", message: "busy" } }, { status: 409 }),
        `Boat API DELETE /sandboxes/${ID} failed (409 conflict): busy`,
      ],
      [() => new Response("boom", { status: 500 }), `Boat API DELETE /sandboxes/${ID} failed (500): boom`],
    ];
    for (const [deleteResponse, message] of cases) {
      const { provider, calls } = setup({ deleteResponse, cli: "ok" });
      await expect(provider.delete(ID)).rejects.toThrow(message);
      expect(calls).toEqual(["api-delete"]);
    }
  });

  test("createSandboxProvider wires the CLI fallback only when boat.bin is an executable file", () => {
    const dir = tempDir("t3-boat-bin-");
    const exe = join(dir, "boat");
    writeFileSync(exe, "#!/bin/sh\nexit 0\n", { mode: 0o755 });
    const notExe = join(dir, "boat-noexec");
    writeFileSync(notExe, "", { mode: 0o644 });
    const make = (bin: string | undefined) =>
      createSandboxProvider({
        provider: { type: "boat-api", apiKey: "boat_secret" },
        boat: { bin, hostVisibility: "private" },
      } as unknown as SentinelConfig) as BoatApiProvider;

    const withCli = make(exe).cliFallback as BoatProvider | undefined;
    expect(withCli).toBeInstanceOf(BoatProvider);
    expect(withCli?.bin).toBe(exe);
    expect(make(undefined).cliFallback).toBeUndefined();
    expect(make(join(dir, "missing")).cliFallback).toBeUndefined();
    expect(make(notExe).cliFallback).toBeUndefined();
    expect(make(dir).cliFallback).toBeUndefined();
  });
});

describe("BoatApiProvider treats idle as ready (Boat reports live VMs as idle)", () => {
  const BASE = "https://boat.dev/api/v1";
  const ID = "bx_ready123";

  /** Mock Boat API: POST /sandboxes answers `postState`; each GET returns the next entry of `polled` (the last repeats). */
  function readyMock(opts: { postState?: string; polled: string[] }) {
    const calls: string[] = [];
    let gets = 0;
    const fetch = async (input: string | URL, init?: RequestInit): Promise<Response> => {
      const url = String(input);
      const method = init?.method ?? "GET";
      calls.push(`${method} ${url.slice(BASE.length)}`);
      if (url === `${BASE}/sandboxes` && method === "POST") {
        return Response.json({ ok: true, sandbox: { id: ID, name: "smoke", state: opts.postState ?? "provisioning" } }, { status: 202 });
      }
      if (url === `${BASE}/sandboxes/${ID}/resume` && method === "POST") {
        return Response.json({ ok: true, sandbox: { id: ID, state: "starting" } }, { status: 202 });
      }
      if (url === `${BASE}/sandboxes/${ID}` && method === "GET") {
        const state = opts.polled[Math.min(gets++, opts.polled.length - 1)];
        return Response.json({ ok: true, sandbox: { id: ID, name: "smoke", state } });
      }
      return Response.json({ error: "unexpected", url, method }, { status: 500 });
    };
    const polls = () => calls.filter((c) => c === `GET /sandboxes/${ID}`).length;
    return { fetch, calls, polls };
  }

  const provider = (fetch: ReturnType<typeof readyMock>["fetch"], readyTimeoutMs = 5_000) =>
    new BoatApiProvider({ apiKey: "boat_secret", fetch, pollIntervalMs: 1, readyTimeoutMs });

  test("create: POST answers a pending state, polling reaches idle -> resolves with the id", async () => {
    const mock = readyMock({ postState: "provisioning", polled: ["provisioning", "starting", "idle"] });
    expect(await provider(mock.fetch).create({ name: "smoke", size: "default" })).toBe(ID);
    expect(mock.polls()).toBe(3);
  });

  test("create: POST already answers idle -> no polling", async () => {
    const mock = readyMock({ postState: "idle", polled: ["idle"] });
    expect(await provider(mock.fetch).create({ name: "smoke", size: "default" })).toBe(ID);
    expect(mock.polls()).toBe(0);
  });

  test("create: running is still accepted", async () => {
    const mock = readyMock({ postState: "provisioning", polled: ["starting", "running"] });
    expect(await provider(mock.fetch).create({ name: "smoke", size: "default" })).toBe(ID);
    expect(mock.polls()).toBe(2);
  });

  test("resume from stopped: polling reaches idle -> resumed", async () => {
    const mock = readyMock({ polled: ["stopped", "starting", "idle"] });
    expect(await provider(mock.fetch).resume(ID, "default")).toBe("resumed");
    expect(mock.calls[0]).toBe(`POST /sandboxes/${ID}/resume`);
    expect(mock.polls()).toBe(3);
  });

  test("resume: running is still accepted", async () => {
    const mock = readyMock({ polled: ["stopped", "running"] });
    expect(await provider(mock.fetch).resume(ID, "default")).toBe("resumed");
  });

  test("neither running nor idle -> create and resume still time out", async () => {
    const create = readyMock({ postState: "provisioning", polled: ["provisioning"] });
    await expect(provider(create.fetch, 30).create({ name: "smoke", size: "default" })).rejects.toThrow(
      `Timed out waiting for Boat sandbox ${ID} to reach running/idle`,
    );
    const resume = readyMock({ polled: ["stopped"] });
    await expect(provider(resume.fetch, 30).resume(ID, "default")).rejects.toThrow(
      `Timed out waiting for Boat sandbox ${ID} to reach running/idle`,
    );
  });

  test("info still reports idle as idle (states are not rewritten)", async () => {
    const mock = readyMock({ polled: ["idle"] });
    expect((await provider(mock.fetch).info(ID)).state).toBe("idle");
  });
});
