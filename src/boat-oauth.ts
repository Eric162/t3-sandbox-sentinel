import { createHash, randomBytes } from "node:crypto";
import { existsSync, mkdirSync, readFileSync, renameSync, rmSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import type { SentinelConfig } from "./config.ts";

export const BOAT_DEFAULT_API_BASE = "https://boat.dev/api/v1";
export const BOAT_DEFAULT_OAUTH_BASE = "https://boat.dev/api/boat/oauth2";

/**
 * Minimum-privilege scopes Sentinel requests when connecting a user's Boat account via "Sign in with Boat".
 * Note `sandbox.delete-own`: Sentinel can only delete sandboxes it created itself, never the user's other VMs.
 */
export const BOAT_DEFAULT_OAUTH_SCOPES = [
  "account.read",
  "sandbox.read",
  "sandbox.create",
  "sandbox.stop",
  "sandbox.resume",
  "sandbox.delete-own",
  "exec",
  "file.read",
  "file.write",
  "host",
  "snapshot.read",
  "snapshot.write",
] as const;

export interface BoatOAuthAccount {
  id?: string;
  email?: string;
  name?: string;
}

export interface BoatOAuthOrg {
  id: string;
  name: string;
  slug?: string;
}

export interface BoatOAuthStoredTokens {
  accessToken: string;
  refreshToken: string | null;
  expiresAt: string;
  scopes: string[];
  account: BoatOAuthAccount | null;
  orgs: BoatOAuthOrg[];
  activeOrg: string | null;
  connectedAt: string;
}

export interface BoatOAuthPublicStatus {
  configured: boolean;
  connected: boolean;
  account: BoatOAuthAccount | null;
  orgs: BoatOAuthOrg[];
  activeOrg: string | null;
  scopes: string[];
  expiresAt: string | null;
  connectedAt: string | null;
  redirectUri: string;
}

export interface BoatOAuthConfig {
  clientId: string;
  clientSecret?: string;
  redirectUri: string;
  scopes?: string[];
  apiBaseUrl?: string;
  oauthBaseUrl?: string;
}

/**
 * The Sign in with Boat manager `serve` uses: built only for `provider.type: boat-api` with a `clientId`,
 * reading and refreshing `<stateDir>/boat-oauth.json`. Returns undefined otherwise (static API key or other provider).
 */
export function createBoatOAuthManagerFromConfig(config: SentinelConfig): BoatOAuthManager | undefined {
  const prov = config.provider;
  if (prov?.type !== "boat-api" || !prov.clientId) return undefined;
  return new BoatOAuthManager(config.stateDir, {
    clientId: prov.clientId,
    clientSecret: prov.clientSecret,
    redirectUri: prov.redirectUri ?? `https://${config.controlHost}/auth/boat/callback`,
    scopes: prov.scopes,
    apiBaseUrl: prov.baseUrl,
    oauthBaseUrl: prov.oauthBaseUrl,
  });
}

interface PendingAuthFlow {
  codeVerifier: string;
  createdAt: number;
  redirectUri: string;
}

type FetchLike = (input: string | URL, init?: RequestInit) => Promise<Response>;

const PKCE_TTL_MS = 10 * 60_000;
const REFRESH_LEEWAY_MS = 60_000;

/**
 * Manages "Sign in with Boat" (OAuth 2.0 + PKCE S256) credentials on the Sentinel host:
 * - Persists tokens to `<stateDir>/boat-oauth.json` with mode `0600` (atomic rename; never inside `state.json`).
 * - Single-flight refresh with strict refresh-token rotation (Boat revokes the connection if an old
 *   refresh token is replayed after 1 minute).
 * - Tracks granted scopes & accessible organizations so `BoatApiProvider` adapts dynamically.
 */
export class BoatOAuthManager {
  readonly filePath: string;
  private readonly fetchImpl: FetchLike;
  private readonly now: () => number;
  private readonly apiBaseUrl: string;
  private readonly oauthBaseUrl: string;
  private readonly requestedScopes: string[];
  private readonly pending = new Map<string, PendingAuthFlow>();
  private tokens: BoatOAuthStoredTokens | null = null;
  private refreshInFlight: Promise<BoatOAuthStoredTokens> | null = null;

  constructor(
    private readonly stateDir: string,
    private readonly cfg: BoatOAuthConfig,
    opts: { fetch?: FetchLike; now?: () => number } = {},
  ) {
    this.filePath = join(stateDir, "boat-oauth.json");
    this.fetchImpl = opts.fetch ?? ((input, init) => fetch(input, init));
    this.now = opts.now ?? Date.now;
    this.apiBaseUrl = (cfg.apiBaseUrl ?? BOAT_DEFAULT_API_BASE).replace(/\/+$/, "");
    this.oauthBaseUrl = (cfg.oauthBaseUrl ?? BOAT_DEFAULT_OAUTH_BASE).replace(/\/+$/, "");
    this.requestedScopes = cfg.scopes && cfg.scopes.length > 0 ? cfg.scopes : [...BOAT_DEFAULT_OAUTH_SCOPES];
    this.tokens = this.loadFromDisk();
  }

  private loadFromDisk(): BoatOAuthStoredTokens | null {
    if (!existsSync(this.filePath)) return null;
    try {
      const raw = JSON.parse(readFileSync(this.filePath, "utf8")) as Partial<BoatOAuthStoredTokens>;
      if (!raw || typeof raw.accessToken !== "string" || !raw.accessToken) return null;
      return {
        accessToken: raw.accessToken,
        refreshToken: typeof raw.refreshToken === "string" && raw.refreshToken ? raw.refreshToken : null,
        expiresAt: typeof raw.expiresAt === "string" ? raw.expiresAt : new Date(0).toISOString(),
        scopes: Array.isArray(raw.scopes) ? raw.scopes.map(String) : [],
        account: raw.account && typeof raw.account === "object" ? raw.account : null,
        orgs: Array.isArray(raw.orgs) ? raw.orgs : [],
        activeOrg: typeof raw.activeOrg === "string" && raw.activeOrg ? raw.activeOrg : null,
        connectedAt: typeof raw.connectedAt === "string" ? raw.connectedAt : new Date().toISOString(),
      };
    } catch (err) {
      console.warn(`[boat-oauth] failed to read ${this.filePath}:`, err);
      return null;
    }
  }

  private saveToDisk(next: BoatOAuthStoredTokens | null): void {
    this.tokens = next;
    if (!next) {
      rmSync(this.filePath, { force: true });
      return;
    }
    mkdirSync(dirname(this.filePath), { recursive: true, mode: 0o700 });
    const tmp = `${this.filePath}.tmp`;
    writeFileSync(tmp, JSON.stringify(next, null, 2), { mode: 0o600 });
    renameSync(tmp, this.filePath);
  }

  private prunePending(): void {
    const cutoff = this.now() - PKCE_TTL_MS;
    for (const [state, entry] of this.pending) {
      if (entry.createdAt < cutoff) this.pending.delete(state);
    }
  }

  /** Starts a PKCE S256 authorization flow and returns the Boat authorize URL + CSRF state. */
  createAuthorizeUrl(overrideRedirectUri?: string): { url: string; state: string } {
    this.prunePending();
    const state = randomBytes(24).toString("base64url");
    const codeVerifier = randomBytes(48).toString("base64url");
    const codeChallenge = createHash("sha256").update(codeVerifier).digest("base64url");
    const redirectUri = overrideRedirectUri ?? this.cfg.redirectUri;

    this.pending.set(state, { codeVerifier, createdAt: this.now(), redirectUri });
    const params = new URLSearchParams({
      response_type: "code",
      client_id: this.cfg.clientId,
      redirect_uri: redirectUri,
      scope: this.requestedScopes.join(" "),
      state,
      code_challenge: codeChallenge,
      code_challenge_method: "S256",
    });
    return {
      url: `${this.oauthBaseUrl}/authorize?${params.toString()}`,
      state,
    };
  }

  /** Completes the OAuth callback, verifies PKCE state, exchanges code for tokens, and discovers account/orgs. */
  async completeCallback(params: { code?: string | null; state?: string | null; error?: string | null; errorDescription?: string | null }): Promise<BoatOAuthPublicStatus> {
    this.prunePending();
    const state = params.state?.trim() ?? "";
    const flow = state ? this.pending.get(state) : undefined;
    if (state) this.pending.delete(state);
    if (!flow) {
      throw new Error("Invalid or expired Boat OAuth state. Start Sign in with Boat again.");
    }
    if (params.error) {
      throw new Error(params.errorDescription || `Boat authorization cancelled (${params.error})`);
    }
    const code = params.code?.trim() ?? "";
    if (!code) {
      throw new Error("Boat OAuth callback missing authorization code");
    }

    const form = new URLSearchParams({
      grant_type: "authorization_code",
      code,
      redirect_uri: flow.redirectUri,
      code_verifier: flow.codeVerifier,
      client_id: this.cfg.clientId,
    });
    if (this.cfg.clientSecret) form.set("client_secret", this.cfg.clientSecret);

    const tokenRes = await this.fetchImpl(`${this.oauthBaseUrl}/token`, {
      method: "POST",
      headers: { "content-type": "application/x-www-form-urlencoded", accept: "application/json" },
      body: form.toString(),
      signal: AbortSignal.timeout(20_000),
    });
    const payload = (await tokenRes.json().catch(() => ({}))) as {
      access_token?: string;
      refresh_token?: string;
      expires_in?: number;
      scope?: string;
      error?: string;
      error_description?: string;
    };
    if (!tokenRes.ok || !payload.access_token) {
      throw new Error(
        `Boat OAuth token exchange failed: ${payload.error_description || payload.error || `HTTP ${tokenRes.status}`}`,
      );
    }

    const expiresInSecs = typeof payload.expires_in === "number" && payload.expires_in > 0 ? payload.expires_in : 3600;
    const scopes = typeof payload.scope === "string"
      ? payload.scope.split(/\s+/).map((s) => s.trim()).filter(Boolean)
      : [...this.requestedScopes];

    const profile = await this.discoverProfile(payload.access_token, scopes);
    const activeOrg =
      this.tokens?.activeOrg && profile.orgs.some((o) => o.id === this.tokens?.activeOrg || o.name === this.tokens?.activeOrg)
        ? this.tokens.activeOrg
        : profile.orgs.length === 1
          ? profile.orgs[0].id
          : null;

    this.saveToDisk({
      accessToken: payload.access_token,
      refreshToken: payload.refresh_token ?? null,
      expiresAt: new Date(this.now() + expiresInSecs * 1000).toISOString(),
      scopes,
      account: profile.account,
      orgs: profile.orgs,
      activeOrg,
      connectedAt: new Date(this.now()).toISOString(),
    });
    console.log(
      `[boat-oauth] connected Boat account (${profile.account?.email ?? profile.account?.name ?? "unknown"}, scopes=${scopes.length})`,
    );
    return this.getStatus();
  }

  /**
   * Imports Boat OAuth tokens obtained via Better Auth's "Sign in with Boat" flow so 1 click
   * both authenticates the dashboard session and connects `BoatApiProvider`.
   */
  async importExternalTokens(input: {
    accessToken: string;
    refreshToken: string | null;
    expiresAt: string;
    scopes: string[];
  }): Promise<BoatOAuthPublicStatus> {
    const profile = await this.discoverProfile(input.accessToken, input.scopes);
    const activeOrg =
      this.tokens?.activeOrg && profile.orgs.some((o) => o.id === this.tokens?.activeOrg || o.name === this.tokens?.activeOrg)
        ? this.tokens.activeOrg
        : profile.orgs.length === 1
          ? profile.orgs[0].id
          : null;
    this.saveToDisk({
      accessToken: input.accessToken,
      refreshToken: input.refreshToken,
      expiresAt: input.expiresAt,
      scopes: input.scopes,
      account: profile.account,
      orgs: profile.orgs,
      activeOrg,
      connectedAt: new Date(this.now()).toISOString(),
    });
    console.log(
      `[boat-oauth] synced Boat OAuth tokens from dashboard sign-in (${profile.account?.email ?? profile.account?.name ?? "unknown"})`,
    );
    return this.getStatus();
  }

  private async discoverProfile(
    accessToken: string,
    scopes: string[],
  ): Promise<{ account: BoatOAuthAccount | null; orgs: BoatOAuthOrg[] }> {
    if (scopes.length > 0 && !scopes.includes("account.read") && !scopes.includes("*")) {
      return { account: null, orgs: [] };
    }
    const headers = { authorization: `Bearer ${accessToken}`, accept: "application/json" };
    let account: BoatOAuthAccount | null = null;
    let orgs: BoatOAuthOrg[] = [];
    try {
      const meRes = await this.fetchImpl(`${this.apiBaseUrl}/me`, { headers, signal: AbortSignal.timeout(10_000) });
      if (meRes.ok) {
        const raw = (await meRes.json()) as { user?: BoatOAuthAccount; id?: string; email?: string; name?: string };
        const u = raw.user ?? raw;
        if (u && (u.id || u.email || u.name)) {
          account = { ...(u.id ? { id: u.id } : {}), ...(u.email ? { email: u.email } : {}), ...(u.name ? { name: u.name } : {}) };
        }
      }
    } catch {
      // non-fatal
    }
    try {
      const orgsRes = await this.fetchImpl(`${this.apiBaseUrl}/orgs`, { headers, signal: AbortSignal.timeout(10_000) });
      if (orgsRes.ok) {
        const raw = (await orgsRes.json()) as { orgs?: Array<{ id?: string; name?: string; slug?: string }>; organizations?: Array<{ id?: string; name?: string; slug?: string }> };
        const list = raw.orgs ?? raw.organizations ?? [];
        orgs = list
          .filter((o): o is { id: string; name: string; slug?: string } => typeof o?.id === "string" && typeof o?.name === "string")
          .map((o) => ({ id: o.id, name: o.name, ...(o.slug ? { slug: o.slug } : {}) }));
      }
    } catch {
      // non-fatal
    }
    return { account, orgs };
  }

  /** Returns a valid Bearer access token, rotating the refresh token atomically when near expiry. */
  async getValidAccessToken(forceRefresh = false): Promise<string> {
    const cur = this.tokens;
    if (!cur) {
      throw new Error("Boat OAuth is not connected yet. Open the Sentinel dashboard and click \"Sign in with Boat\".");
    }
    const expiresAtMs = Date.parse(cur.expiresAt);
    const needsRefresh = forceRefresh || !Number.isFinite(expiresAtMs) || expiresAtMs - this.now() <= REFRESH_LEEWAY_MS;
    if (!needsRefresh) return cur.accessToken;
    if (!cur.refreshToken) {
      if (Number.isFinite(expiresAtMs) && expiresAtMs > this.now()) return cur.accessToken;
      throw new Error("Boat OAuth access token expired and no refresh token is stored. Sign in with Boat again.");
    }
    const updated = await this.refreshTokens();
    return updated.accessToken;
  }

  private refreshTokens(): Promise<BoatOAuthStoredTokens> {
    if (this.refreshInFlight) return this.refreshInFlight;
    const cur = this.tokens;
    if (!cur?.refreshToken) {
      return Promise.reject(new Error("No Boat refresh token available"));
    }
    const run = (async () => {
      const form = new URLSearchParams({
        grant_type: "refresh_token",
        refresh_token: cur.refreshToken!,
        client_id: this.cfg.clientId,
      });
      if (this.cfg.clientSecret) form.set("client_secret", this.cfg.clientSecret);
      const res = await this.fetchImpl(`${this.oauthBaseUrl}/token`, {
        method: "POST",
        headers: { "content-type": "application/x-www-form-urlencoded", accept: "application/json" },
        body: form.toString(),
        signal: AbortSignal.timeout(20_000),
      });
      const payload = (await res.json().catch(() => ({}))) as {
        access_token?: string;
        refresh_token?: string;
        expires_in?: number;
        scope?: string;
        error?: string;
        error_description?: string;
      };
      if (!res.ok || !payload.access_token) {
        if (payload.error === "invalid_grant") {
          this.saveToDisk(null);
        }
        throw new Error(
          `Boat OAuth refresh failed: ${payload.error_description || payload.error || `HTTP ${res.status}`}`,
        );
      }
      const expiresInSecs = typeof payload.expires_in === "number" && payload.expires_in > 0 ? payload.expires_in : 3600;
      const next: BoatOAuthStoredTokens = {
        ...cur,
        accessToken: payload.access_token,
        // Boat rotates the refresh token on every refresh; always persist the newest one immediately
        refreshToken: payload.refresh_token ?? cur.refreshToken,
        expiresAt: new Date(this.now() + expiresInSecs * 1000).toISOString(),
        scopes:
          typeof payload.scope === "string"
            ? payload.scope.split(/\s+/).map((s) => s.trim()).filter(Boolean)
            : cur.scopes,
      };
      this.saveToDisk(next);
      return next;
    })().finally(() => {
      this.refreshInFlight = null;
    });
    this.refreshInFlight = run;
    return run;
  }

  /** Revokes the refresh token at Boat and removes stored credentials locally. */
  async disconnect(): Promise<void> {
    const cur = this.tokens;
    this.saveToDisk(null);
    if (!cur?.refreshToken) return;
    const form = new URLSearchParams({ token: cur.refreshToken, client_id: this.cfg.clientId });
    if (this.cfg.clientSecret) form.set("client_secret", this.cfg.clientSecret);
    await this.fetchImpl(`${this.oauthBaseUrl}/revoke`, {
      method: "POST",
      headers: { "content-type": "application/x-www-form-urlencoded" },
      body: form.toString(),
      signal: AbortSignal.timeout(10_000),
    }).catch((err) => {
      console.warn("[boat-oauth] remote token revoke failed (local tokens cleared):", err);
    });
  }

  setActiveOrg(org: string | null): BoatOAuthPublicStatus {
    if (!this.tokens) throw new Error("Boat OAuth is not connected");
    const trimmed = org?.trim() || null;
    this.saveToDisk({ ...this.tokens, activeOrg: trimmed });
    return this.getStatus();
  }

  isConnected(): boolean {
    return this.tokens !== null;
  }

  getActiveOrg(): string | null {
    return this.tokens?.activeOrg ?? null;
  }

  getScopes(): string[] {
    return this.tokens ? [...this.tokens.scopes] : [];
  }

  hasScope(scope: string): boolean {
    if (!this.tokens) return true; // optimistic before first sign-in so UI shows full capability set
    if (this.tokens.scopes.length === 0) return true;
    if (this.tokens.scopes.includes("*")) return true;
    if (scope === "sandbox.delete-own" && this.tokens.scopes.includes("sandbox.delete")) return true;
    return this.tokens.scopes.includes(scope);
  }

  getStatus(): BoatOAuthPublicStatus {
    return {
      configured: true,
      connected: this.tokens !== null,
      account: this.tokens?.account ?? null,
      orgs: this.tokens?.orgs ?? [],
      activeOrg: this.tokens?.activeOrg ?? null,
      scopes: this.tokens ? [...this.tokens.scopes] : [],
      expiresAt: this.tokens?.expiresAt ?? null,
      connectedAt: this.tokens?.connectedAt ?? null,
      redirectUri: this.cfg.redirectUri,
    };
  }
}
