import { createHash } from "node:crypto";
import { chmodSync, existsSync, mkdirSync } from "node:fs";
import { dirname, join } from "node:path";
import { Database } from "bun:sqlite";
import { betterAuth } from "better-auth";
import { getMigrations } from "better-auth/db/migration";
import { genericOAuth } from "better-auth/plugins";
import {
  BOAT_DEFAULT_API_BASE,
  BOAT_DEFAULT_OAUTH_BASE,
  BOAT_DEFAULT_OAUTH_SCOPES,
  type BoatOAuthManager,
} from "./boat-oauth.ts";
import type { DashboardAuthConfig, SentinelConfig } from "./config.ts";

export interface DashboardSessionUser {
  id: string;
  email: string;
  name: string;
}

export interface DashboardAuthStatus {
  enabled: boolean;
  boatOAuthEnabled: boolean;
  hasOwner: boolean;
  allowSignUp: boolean;
  user: DashboardSessionUser | null;
}

type FetchLike = (input: string | URL, init?: RequestInit) => Promise<Response>;

interface BetterAuthInstance {
  handler: (request: Request) => Promise<Response>;
  options: Parameters<typeof getMigrations>[0];
  api: {
    getSession: (input: {
      headers: Headers;
    }) => Promise<{ user?: { id?: string; email?: string; name?: string } } | null>;
  };
}

/**
 * Better Auth + `bun:sqlite` (`<stateDir>/auth.sqlite`) authentication for the Sentinel Dashboard.
 *
 * Security model:
 * - Zero external DB server: stores `user`, `session`, `account`, `verification` in `<stateDir>/auth.sqlite` (mode 0600).
 * - Supports **Sign in with Boat** (OAuth 2 + PKCE via `genericOAuth`) AND Email/Password login.
 * - **Owner lock** (default): only emails in `allowedEmails` (or the very first user to sign up/in) can
 *   create an account, preventing strangers from registering on a self-hosted Sentinel.
 * - Signing in with Boat via Better Auth automatically syncs the Boat access/refresh tokens into
 *   `BoatOAuthManager`, so 1 click logs you into the dashboard AND connects `BoatApiProvider`.
 */
export class DashboardAuth {
  readonly dbPath: string;
  readonly boatOAuthEnabled: boolean;
  private readonly db: Database;
  private readonly auth: BetterAuthInstance;
  private readonly allowedEmails: Set<string> | null;
  private readonly allowSignUp: boolean;
  private readonly baseUrl: string;
  private readyPromise: Promise<void> | null = null;
  private closed = false;

  constructor(
    config: SentinelConfig,
    opts: {
      boatOAuth?: BoatOAuthManager;
      fetch?: FetchLike;
      dbPath?: string;
    } = {},
  ) {
    const authCfg: DashboardAuthConfig = config.security?.dashboardAuth ?? {};
    this.dbPath = opts.dbPath ?? join(config.stateDir, "auth.sqlite");
    mkdirSync(dirname(this.dbPath), { recursive: true, mode: 0o700 });
    this.db = new Database(this.dbPath);
    if (existsSync(this.dbPath)) {
      try {
        chmodSync(this.dbPath, 0o600);
      } catch {
        // ignore on non-POSIX filesystems
      }
    }

    const fetchImpl = opts.fetch ?? ((input, init) => fetch(input, init));
    this.allowedEmails =
      authCfg.allowedEmails && authCfg.allowedEmails.length > 0
        ? new Set(authCfg.allowedEmails.map((e) => e.trim().toLowerCase()).filter(Boolean))
        : null;
    this.allowSignUp = authCfg.allowSignUp === true;

    // Derive a deterministic 32+ char Better Auth secret from controlSecret unless explicitly overridden
    const secret =
      authCfg.secret?.trim() ||
      createHash("sha256").update(`t3-boat-sentinel-better-auth:${config.controlSecret}`).digest("hex");

    this.baseUrl = (authCfg.baseUrl ?? `https://${config.controlHost}`).replace(/\/+$/, "");

    const boatProviderCfg = config.provider?.type === "boat-api" && config.provider.clientId ? config.provider : null;
    this.boatOAuthEnabled = boatProviderCfg !== null;

    const trustedOrigins = Array.from(
      new Set([
        this.baseUrl,
        `https://${config.controlHost}`,
        `http://${config.listenHost}:${config.listenPort}`,
        "http://127.0.0.1",
        "http://localhost",
      ]),
    );

    const boatApiBase = (boatProviderCfg?.baseUrl ?? BOAT_DEFAULT_API_BASE).replace(/\/+$/, "");
    const boatOAuthBase = (boatProviderCfg?.oauthBaseUrl ?? BOAT_DEFAULT_OAUTH_BASE).replace(/\/+$/, "");
    const boatScopes =
      boatProviderCfg?.scopes && boatProviderCfg.scopes.length > 0
        ? boatProviderCfg.scopes
        : [...BOAT_DEFAULT_OAUTH_SCOPES];

    const syncBoatAccountTokens = async (account: Record<string, unknown>) => {
      if (!opts.boatOAuth || account.providerId !== "boat") return;
      const accessToken = typeof account.accessToken === "string" ? account.accessToken : "";
      if (!accessToken) return;
      const refreshToken = typeof account.refreshToken === "string" ? account.refreshToken : null;
      const expiresAt =
        account.accessTokenExpiresAt instanceof Date
          ? account.accessTokenExpiresAt.toISOString()
          : typeof account.accessTokenExpiresAt === "string"
            ? account.accessTokenExpiresAt
            : new Date(Date.now() + 3600_000).toISOString();
      const scopeStr = typeof account.scope === "string" ? account.scope : "";
      const scopes = scopeStr ? scopeStr.split(/[\s,]+/).filter(Boolean) : boatScopes;
      await opts.boatOAuth.importExternalTokens({
        accessToken,
        refreshToken,
        expiresAt,
        scopes,
      });
    };

    const plugins = boatProviderCfg
      ? [
          genericOAuth({
            config: [
              {
                providerId: "boat",
                clientId: boatProviderCfg.clientId!,
                ...(boatProviderCfg.clientSecret ? { clientSecret: boatProviderCfg.clientSecret } : {}),
                authorizationUrl: `${boatOAuthBase}/authorize`,
                tokenUrl: `${boatOAuthBase}/token`,
                userInfoUrl: `${boatApiBase}/me`,
                scopes: boatScopes,
                pkce: true,
                getUserInfo: async (tokens) => {
                  const accessToken = tokens.accessToken;
                  if (!accessToken) return null;
                  const res = await fetchImpl(`${boatApiBase}/me`, {
                    headers: { authorization: `Bearer ${accessToken}`, accept: "application/json" },
                    signal: AbortSignal.timeout(10_000),
                  });
                  if (!res.ok) return null;
                  const raw = (await res.json()) as {
                    user?: { id?: string; email?: string; name?: string; image?: string };
                    id?: string;
                    email?: string;
                    name?: string;
                    image?: string;
                  };
                  const u = raw.user ?? raw;
                  const id = String(u.id ?? u.email ?? "").trim();
                  const email = String(u.email ?? (id ? `${id}@boat.local` : "")).trim();
                  if (!id || !email) return null;
                  return {
                    id,
                    email,
                    name: String(u.name ?? email.split("@")[0] ?? "Boat User"),
                    emailVerified: true,
                    ...(u.image ? { image: u.image } : {}),
                  };
                },
              },
            ],
          }),
        ]
      : [];

    this.auth = betterAuth({
      database: this.db,
      secret,
      baseURL: this.baseUrl,
      basePath: "/api/auth",
      trustedOrigins: (req) => {
        const origin = req?.headers.get("origin");
        if (origin && /^https?:\/\/(127\.0\.0\.1|localhost)(:\d+)?$/i.test(origin)) {
          return [...trustedOrigins, origin];
        }
        return trustedOrigins;
      },
      emailAndPassword: {
        enabled: true,
        minPasswordLength: 8,
      },
      advanced: {
        cookiePrefix: "t3_sentinel",
      },
      plugins,
      databaseHooks: {
        user: {
          create: {
            before: async (user) => {
              const email = String(user.email ?? "").trim().toLowerCase();
              if (this.allowedEmails && !this.allowedEmails.has(email)) {
                throw new Error(`Email "${email}" is not allowed to register on this Sentinel instance.`);
              }
              if (!this.allowSignUp && this.countUsers() > 0) {
                throw new Error("Sentinel owner account is already registered. Sign in with the owner account.");
              }
              return { data: user };
            },
          },
        },
        account: {
          create: {
            after: async (account) => {
              await syncBoatAccountTokens(account as unknown as Record<string, unknown>);
            },
          },
          update: {
            after: async (account) => {
              await syncBoatAccountTokens(account as unknown as Record<string, unknown>);
            },
          },
        },
      },
    });
  }

  /** Ensures Better Auth's SQLite tables exist (idempotent, single-flight). */
  async ensureReady(): Promise<void> {
    if (this.closed) return;
    if (!this.readyPromise) {
      this.readyPromise = (async () => {
        const mig = await getMigrations(this.auth.options);
        if (mig.toBeCreated.length > 0 || mig.toBeAdded.length > 0) {
          await mig.runMigrations();
        }
      })().catch((err) => {
        this.readyPromise = null;
        throw err;
      });
    }
    return this.readyPromise;
  }

  private countUsers(): number {
    try {
      const row = this.db.query("SELECT COUNT(*) as count FROM user").get() as { count?: number } | null;
      return Number(row?.count ?? 0);
    } catch {
      return 0;
    }
  }

  async hasOwnerUser(): Promise<boolean> {
    await this.ensureReady();
    return this.countUsers() > 0;
  }

  /** Handles all `/api/auth/*` Better Auth requests. */
  async handle(req: Request): Promise<Response> {
    await this.ensureReady();
    return this.auth.handler(req);
  }

  /** Verifies a Better Auth session cookie on an incoming request; returns the signed-in user or null. */
  async getSessionUser(headers: Headers): Promise<DashboardSessionUser | null> {
    const cookie = headers.get("cookie");
    if (!cookie || !cookie.includes("t3_sentinel")) return null;
    await this.ensureReady();
    try {
      const session = await this.auth.api.getSession({ headers });
      const user = session?.user;
      if (!user?.id || !user?.email) return null;
      if (this.allowedEmails && !this.allowedEmails.has(user.email.toLowerCase())) {
        return null;
      }
      return {
        id: user.id,
        email: user.email,
        name: user.name || user.email,
      };
    } catch {
      return null;
    }
  }

  async getStatus(headers: Headers): Promise<DashboardAuthStatus> {
    await this.ensureReady();
    const user = await this.getSessionUser(headers);
    return {
      enabled: true,
      boatOAuthEnabled: this.boatOAuthEnabled,
      hasOwner: this.countUsers() > 0,
      allowSignUp: this.allowSignUp,
      user,
    };
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    try {
      this.db.close();
    } catch {
      // ignore
    }
  }
}
