import { randomBytes } from "node:crypto";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import type { SentinelConfig } from "./config.ts";
import { remotePath } from "./provision-bundle.ts";
import { hasCapability, isLiveSandboxState, type SandboxProvider } from "./providers/types.ts";

/**
 * Live smoke run of a sandbox provider through every `SandboxProvider` call the Hub and lifecycle make:
 * create (waits until the VM is up) -> info -> list -> exec -> upload (home, relative, /tmp, /dev/shm, /opt)
 * -> download -> exposePort -> listSnapshots -> sleep (pause) -> resume -> exec -> uploaded file survived
 * -> [saveSnapshot] -> delete. Driven by `scripts/boat-api-smoke.ts` against the real Boat API; kept here
 * so it is typechecked and tested.
 */

/** Smallest Boat machine type (2 vCPU / 4 GB). */
export const SMOKE_DEFAULT_SIZE = "default";

/** Port of the throwaway HTTP server the smoke run exposes. */
export const SMOKE_HTTP_PORT = 18080;

export interface SmokeArgs {
  snapshot?: string;
  size: string;
  /** Also run `saveSnapshot` (leaves a saved snapshot in the account; its name is printed for removal). */
  withSnapshot: boolean;
}

export function parseSmokeArgs(argv: string[]): SmokeArgs {
  const out: SmokeArgs = { size: SMOKE_DEFAULT_SIZE, withSnapshot: false };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const value = (): string => {
      const v = argv[++i];
      if (!v || v.startsWith("--")) throw new Error(`${arg} needs a value`);
      return v;
    };
    if (arg === "--snapshot") out.snapshot = value();
    else if (arg === "--size") out.size = value();
    else if (arg === "--with-snapshot") out.withSnapshot = true;
    else throw new Error(`Unknown argument "${arg}" (usage: [--snapshot <name>] [--size <type>] [--with-snapshot])`);
  }
  return out;
}

/**
 * Throwaway VM name. Never starts with `boat.sandboxPrefix`: the production reaper deletes unknown VMs
 * carrying that prefix as orphans.
 */
export function smokeSandboxName(config: Pick<SentinelConfig, "boat">, now = new Date()): string {
  const stamp = now.toISOString().replace(/[-:]/g, "").replace(/\..*$/, "").replace("T", "-").toLowerCase();
  const name = `smoke-boat-api-${stamp}`;
  const prefix = config.boat.sandboxPrefix;
  if (prefix && name.startsWith(prefix)) {
    throw new Error(`Smoke VM name "${name}" starts with boat.sandboxPrefix "${prefix}"; the reaper would delete it`);
  }
  return name;
}

/** Why the smoke run must not use this config, or null when it may. */
export function smokeConfigRefusal(config: SentinelConfig): string | null {
  if (config.provider?.type !== "boat-api") {
    return `provider.type is "${config.provider?.type ?? "boat"}", not "boat-api"; point SENTINEL_CONFIG at a boat-api config`;
  }
  return null;
}

export interface SmokeOptions {
  name: string;
  size: string;
  snapshot?: string;
  /** Visibility the Hub passes to `exposePort` (`config.boat.hostVisibility`; default private). */
  hostVisibility?: "public" | "private";
  /** Run `saveSnapshot` into a snapshot named after the VM (opt-in: `--with-snapshot`). */
  withSnapshot?: boolean;
  /** fetch for the HTTP check through the exposed port (tests). */
  fetch?: (input: string | URL, init?: RequestInit) => Promise<Response>;
  /** Poll interval while waiting for stop / deletion (default 2000ms). */
  pollIntervalMs?: number;
  /** How long the stopped state may take after `pause` returns (default 180000ms). */
  stopTimeoutMs?: number;
  /** How long the VM may stay visible after `delete` returns (default 120000ms). */
  goneTimeoutMs?: number;
  log?: (line: string) => void;
}

export interface SmokeResult {
  ok: boolean;
  sandboxId: string | null;
  failedStep?: string;
  reason?: string;
  /** False when the VM may still exist (its id/name was printed for a human to remove). */
  cleanedUp: boolean;
  /** Saved snapshot the run created (`--with-snapshot`), left for a human to remove. */
  savedSnapshot?: string;
}

export interface SmokeRun {
  /** Resolves once every step ran (or the first one failed) and the VM was deleted or reported. */
  done: Promise<SmokeResult>;
  /** Deletes the VM now (idempotent): for SIGINT/SIGTERM. */
  cleanup: () => Promise<boolean>;
}

class StepError extends Error {
  constructor(
    readonly step: string,
    message: string,
  ) {
    super(message);
  }
}

const errText = (err: unknown): string => (err instanceof Error ? err.message : String(err)).replace(/\s+/g, " ").trim();

const isNotFound = (err: unknown): boolean => /\b404\b|not[ _]found/i.test(errText(err));

/** One upload the smoke run checks; `dest` is passed to `upload` exactly as written. */
export interface SmokeUpload {
  step: string;
  dest: string;
  /** Run a plain (non-sudo) `chmod 600` after the upload, like Klav does on its `/dev/shm` files. */
  chmodAfter?: boolean;
}

export function smokeUploads(tag: string): SmokeUpload[] {
  return [
    { step: "upload ~", dest: "~/.t3-smoke/home.txt" },
    { step: "upload rel", dest: ".t3-smoke/relative.txt" },
    { step: "upload /tmp", dest: `/tmp/t3-smoke-${tag}.txt` },
    // The Klav proxy upload that failed in production (`/dev/shm/klav-sandbox.pkg`), then its chmod
    { step: "upload shm", dest: `/dev/shm/t3-smoke-${tag}.pkg`, chmodAfter: true },
    // Outside home and not writable by the login user: needs the sudo branch
    { step: "upload /opt", dest: `/opt/t3-smoke-${tag}/file.txt` },
  ];
}

const VERIFY_MARK = "---t3-smoke---";

/** Prints `<owner> <mode>`, a marker line and the file's contents. */
export function smokeVerifyScript(dest: string, chmodAfter = false): string {
  return `p=${remotePath(dest)}; ${chmodAfter ? `chmod 600 "$p" && ` : ""}stat -c '%U %a' "$p" && echo ${VERIFY_MARK} && cat "$p"`;
}

export function parseVerifyOutput(out: string): { owner: string; content: string } | null {
  const at = out.indexOf(`\n${VERIFY_MARK}\n`);
  if (at < 0) return null;
  return { owner: out.slice(0, at).trim(), content: out.slice(at + VERIFY_MARK.length + 2) };
}

/** Starts a detached static server on an empty dir (never lists $HOME) and waits for its port. */
export function smokeServerScript(port: number, tag: string): string {
  const dir = `/tmp/t3-smoke-www-${tag}`;
  return [
    `mkdir -p ${dir} && echo t3-smoke-www > ${dir}/index.html`,
    // Loopback only, like T3 on 3773: Boat's localhost relay binds the VM's external IPs on this port, so a server
    // on all interfaces makes `host` fail with 500 localhost_relay_failed (seen live 2026-11-29)
    `nohup setsid python3 -m http.server ${port} --directory ${dir} --bind 127.0.0.1 >/dev/null 2>&1 </dev/null &`,
    `for i in $(seq 1 50); do (exec 3<>/dev/tcp/127.0.0.1/${port}) 2>/dev/null && exit 0; sleep 0.2; done`,
    `echo "http server did not listen on ${port}" >&2; exit 1`,
  ].join("\n");
}

export function startBoatApiSmoke(provider: SandboxProvider, opts: SmokeOptions): SmokeRun {
  const log = opts.log ?? ((line: string) => console.log(line));
  const pollMs = opts.pollIntervalMs ?? 2_000;
  const stopTimeoutMs = opts.stopTimeoutMs ?? 180_000;
  const goneTimeoutMs = opts.goneTimeoutMs ?? 120_000;
  let sandboxId: string | null = null;
  let gone = false;
  let cleanupPromise: Promise<boolean> | null = null;
  let cancelled = false;
  let createStarted = false;
  let savedSnapshot: string | undefined;
  const tag = randomBytes(4).toString("hex");
  const visibility = opts.hostVisibility ?? "private";
  const fetchImpl = opts.fetch ?? ((input: string | URL, init?: RequestInit) => fetch(input, init));

  const findByName = async (): Promise<string | null> => {
    const all = await provider.list();
    return all.find((s) => s.name === opts.name)?.id ?? null;
  };

  const doCleanup = async (): Promise<boolean> => {
    if (gone) return true;
    let id = sandboxId;
    if (!id) {
      // `create` may have made the VM and then failed (or been interrupted) before returning its id
      try {
        id = await findByName();
      } catch (err) {
        log(`[smoke] !!! could not list VMs to find "${opts.name}": ${errText(err)}`);
        log(`[smoke] !!! CHECK BY HAND for a Boat VM named ${opts.name} and delete it`);
        return false;
      }
      if (!id) {
        log(`[smoke] cleanup: no VM named ${opts.name} is listed`);
        if (createStarted) {
          // The create request may still land after this list
          log(`[smoke] !!! create was interrupted: CHECK BY HAND in a minute for a Boat VM named ${opts.name}`);
        }
        return true;
      }
      sandboxId = id;
    }
    try {
      await provider.delete(id);
      gone = true;
      log(`[smoke] cleanup: deleted ${id}`);
      return true;
    } catch (err) {
      log(`[smoke] !!! DELETE FAILED for VM ${id} (name ${opts.name}): ${errText(err)}`);
      log(`[smoke] !!! DELETE IT BY HAND: VM id ${id}`);
      return false;
    }
  };

  const cleanup = (): Promise<boolean> => {
    cancelled = true;
    cleanupPromise ??= doCleanup();
    return cleanupPromise;
  };

  const step = async <T>(name: string, fn: () => Promise<T>, describe: (value: T) => string): Promise<T> => {
    if (cancelled) throw new StepError(name, "cancelled");
    const started = Date.now();
    let value: T;
    try {
      value = await fn();
    } catch (err) {
      throw err instanceof StepError ? err : new StepError(name, errText(err));
    }
    log(`[smoke] ${name.padEnd(14)}  ${describe(value)}  (${Date.now() - started} ms)`);
    return value;
  };

  const stateOf = async (id: string): Promise<string> => (await provider.info(id)).state;
  /** State for the step line; a 404 reads as `gone`. */
  const stateOrGone = (id: string): Promise<string> =>
    stateOf(id).catch((err) => {
      if (isNotFound(err)) return "gone (404)";
      throw err;
    });

  const requireLive = async (stepName: string, id: string): Promise<string> => {
    const state = await stateOf(id);
    if (!isLiveSandboxState(state)) throw new StepError(stepName, `VM ${id} is "${state}", expected running or idle`);
    return state;
  };

  const execSmoke = async (stepName: string, id: string): Promise<{ out: string; state: string }> => {
    const r = await provider.exec(id, "echo smoke-ok; uptime", 60);
    const out = r.stdout.trim().replace(/\s+/g, " ");
    if (r.exitCode !== 0) {
      throw new StepError(stepName, `exit ${r.exitCode}: ${(r.stderr.trim() || out).slice(-300)}`);
    }
    if (!r.stdout.includes("smoke-ok")) throw new StepError(stepName, `exit 0 but no "smoke-ok" in output: ${out.slice(-300)}`);
    return { out, state: await stateOf(id) };
  };

  /** `pause` returns while Boat is still snapshotting the VM (`stopping`); a resume then fails. */
  const waitStopped = async (stepName: string, id: string): Promise<string> => {
    const deadline = Date.now() + stopTimeoutMs;
    for (;;) {
      const state = await stateOf(id);
      if (state === "stopped") return state;
      if (Date.now() >= deadline) throw new StepError(stepName, `VM ${id} is "${state}", not stopped, ${stopTimeoutMs} ms after pause`);
      await Bun.sleep(pollMs);
    }
  };

  const waitGone = async (stepName: string, id: string): Promise<string> => {
    const deadline = Date.now() + goneTimeoutMs;
    for (;;) {
      let state: string | null = null;
      try {
        state = await stateOf(id);
      } catch (err) {
        if (isNotFound(err)) return "gone (404)";
        throw err;
      }
      if (state === "deleted") return "gone (deleted)";
      const listed = await provider.list();
      if (!listed.some((s) => s.id === id)) return `gone (not listed; info said "${state}")`;
      if (Date.now() >= deadline) throw new StepError(stepName, `VM ${id} still exists ("${state}") ${goneTimeoutMs} ms after delete`);
      await Bun.sleep(pollMs);
    }
  };

  const localDir = (): string => mkdtempSync(join(tmpdir(), "t3-smoke-"));

  /** Uploads a fresh token to `u.dest` and reads it back with exec: contents must match. */
  const uploadAndVerify = async (id: string, u: SmokeUpload): Promise<{ owner: string; content: string }> => {
    const content = `t3-smoke ${u.step} ${randomBytes(6).toString("hex")}`;
    const dir = localDir();
    try {
      const file = join(dir, "payload");
      writeFileSync(file, content, { mode: 0o644 });
      await provider.upload(id, file, u.dest);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
    const got = await verifyFile(u.step, id, u.dest, u.chmodAfter);
    if (got.content !== content) throw new StepError(u.step, `${u.dest} holds ${JSON.stringify(got.content.slice(0, 80))}, expected what was uploaded`);
    return got;
  };

  const verifyFile = async (stepName: string, id: string, dest: string, chmodAfter = false): Promise<{ owner: string; content: string }> => {
    const out = await provider.execOk(id, smokeVerifyScript(dest, chmodAfter), 30);
    const parsed = parseVerifyOutput(out);
    if (!parsed) throw new StepError(stepName, `unexpected output reading ${dest}: ${out.trim().slice(-200)}`);
    return parsed;
  };

  const downloadAndCompare = async (stepName: string, id: string, src: string, expected: string): Promise<number> => {
    const download = provider.download?.bind(provider);
    if (!download) throw new StepError(stepName, `provider "${provider.name}" has no download (the Hub would not stage sign-ins)`);
    const dir = localDir();
    try {
      const file = join(dir, "downloaded");
      await download(id, src, file, 60);
      const got = readFileSync(file, "utf8");
      if (got !== expected) throw new StepError(stepName, `downloaded ${src} does not match what is on the VM`);
      return got.length;
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  };

  /** The provider has no snapshot delete: name the saved snapshot for a human to remove. */
  const reportSnapshot = () => {
    if (savedSnapshot) log(`[smoke] !!! saved snapshot ${savedSnapshot} may be in the account: DELETE IT BY HAND (boat snapshots)`);
  };

  const run = async (): Promise<SmokeResult> => {
    const total = Date.now();
    try {
      const id = await step(
        "create",
        async () => {
          createStarted = true;
          const created = await provider.create({ name: opts.name, size: opts.size, fromSnapshot: opts.snapshot });
          sandboxId = created;
          return { id: created, state: await stateOf(created) };
        },
        (v) => `id=${v.id} state=${v.state} size=${opts.size}${opts.snapshot ? ` from=${opts.snapshot}` : ""}`,
      ).then((v) => v.id);

      await step("info", () => requireLive("info", id), (s) => `state=${s}`);
      await step(
        "list",
        async () => {
          const listed = (await provider.list()).find((s) => s.id === id);
          if (!listed) throw new StepError("list", `VM ${id} is not in the list`);
          return listed.state;
        },
        (s) => `listed state=${s}`,
      );
      await step("exec", () => execSmoke("exec", id), (v) => `state=${v.state} exit=0 ${v.out}`);

      // The Hub creates ~/.t3-sentinel before its first upload; same here for the home/relative uploads
      await step("prepare", () => provider.execOk(id, "mkdir -p ~/.t3-smoke", 30), () => "mkdir -p ~/.t3-smoke");
      const uploads = smokeUploads(tag);
      const contents = new Map<string, string>();
      for (const u of uploads) {
        const got = await step(u.step, () => uploadAndVerify(id, u), (v) => `${u.dest} content ok owner/mode=${v.owner}`);
        contents.set(u.dest, got.content);
      }
      const homeUpload = uploads[0]!;
      const systemUpload = uploads.at(-1)!;
      for (const [stepName, u] of [
        ["download ~", homeUpload],
        ["download /opt", systemUpload],
      ] as const) {
        await step(stepName, () => downloadAndCompare(stepName, id, u.dest, contents.get(u.dest)!), (n) => `${u.dest} ${n} bytes match`);
      }

      await step(
        "expose port",
        async () => {
          await provider.execOk(id, smokeServerScript(SMOKE_HTTP_PORT, tag), 60);
          const endpoint = await provider.exposePort(id, SMOKE_HTTP_PORT, { visibility });
          if (!endpoint.url) throw new StepError("expose port", "exposePort returned no url");
          // Never print gate headers or a URL query (it can carry a token)
          const origin = new URL(endpoint.url).origin;
          let http: string;
          try {
            const res = await fetchImpl(`${endpoint.url.replace(/\/+$/, "")}/`, {
              headers: endpoint.headers,
              redirect: "manual",
              signal: AbortSignal.timeout(15_000),
            });
            const body = await res.text().catch(() => "");
            http =
              res.status >= 200 && res.status < 300
                ? `http ${res.status}${body.includes("t3-smoke-www") ? " served the test page" : " (unexpected body)"}`
                : `http ${res.status} (not fatal${res.status === 401 || res.status === 403 ? ": private endpoint" : ""})`;
          } catch (err) {
            http = `http check failed (not fatal): ${errText(err).slice(0, 120)}`;
          }
          return { origin, gate: endpoint.headers ? Object.keys(endpoint.headers).join(",") : "none", http };
        },
        (v) => `visibility=${visibility} url=${v.origin} gate headers=${v.gate} ${v.http}`,
      );

      if (!hasCapability(provider, "snapshots") || !provider.listSnapshots) {
        throw new StepError("list snapshots", `provider "${provider.name}" has no snapshots capability (OAuth scopes snapshot.read/write missing?)`);
      }
      const listSnapshots = provider.listSnapshots.bind(provider);
      await step(
        "list snapshots",
        () => listSnapshots(),
        (names) => `${names.length} ready${opts.snapshot ? `, ${opts.snapshot} ${names.includes(opts.snapshot) ? "listed" : "NOT listed"}` : ""}`,
      );

      if (!hasCapability(provider, "pause") || !provider.pause) {
        throw new StepError(
          "sleep",
          `provider "${provider.name}" cannot pause (OAuth scopes sandbox.stop and sandbox.resume missing?); the Hub would skip sleep`,
        );
      }
      const pause = provider.pause.bind(provider);
      await step("sleep (pause)", () => pause(id).then(() => stateOf(id)), (s) => `state=${s} right after pause`);
      await step("info (asleep)", () => waitStopped("info (asleep)", id), (s) => `state=${s} (no longer live)`);

      const resume = provider.resume?.bind(provider);
      if (!resume) throw new StepError("resume", `provider "${provider.name}" has no resume`);
      await step(
        "resume",
        async () => {
          let result;
          try {
            result = await resume(id, opts.size);
          } catch (err) {
            // Same as the Hub: Boat refuses a resume while the stop is still snapshotting; retry once after it
            if (!errText(err).includes("sandbox_stopping")) throw err;
            log(`[smoke] resume: VM still stopping, retrying once it has stopped`);
            await waitStopped("resume", id);
            result = await resume(id, opts.size);
          }
          if (result !== "resumed") throw new StepError("resume", `resume returned "${result}"`);
          return { result, state: await requireLive("resume", id) };
        },
        (v) => `${v.result} state=${v.state}`,
      );

      await step("exec (again)", () => execSmoke("exec (again)", id), (v) => `state=${v.state} exit=0 ${v.out}`);
      // /tmp and /dev/shm need not survive a stop; the home file must
      await step(
        "file survived",
        async () => {
          const got = await verifyFile("file survived", id, homeUpload.dest);
          if (got.content !== contents.get(homeUpload.dest)) throw new StepError("file survived", `${homeUpload.dest} changed across sleep/resume`);
          return got.owner;
        },
        () => `${homeUpload.dest} still there after resume`,
      );

      if (opts.withSnapshot) {
        const saveSnapshot = provider.saveSnapshot?.bind(provider);
        if (!saveSnapshot) throw new StepError("save snapshot", `provider "${provider.name}" has no saveSnapshot`);
        const snapName = opts.name;
        await step(
          "save snapshot",
          async () => {
            savedSnapshot = snapName;
            await saveSnapshot(id, snapName);
            const listed = (await listSnapshots()).includes(snapName);
            if (!listed) throw new StepError("save snapshot", `saved snapshot ${snapName} is not listed as ready`);
            return listed;
          },
          () => `${snapName} ready`,
        );
      }
      await step(
        "delete",
        async () => {
          await provider.delete(id);
          return stateOrGone(id);
        },
        (s) => `state=${s}`,
      );
      await step("confirm gone", () => waitGone("confirm gone", id), (s) => s);
      gone = true;
      log(`[smoke] OK: all steps passed in ${Date.now() - total} ms`);
      reportSnapshot();
      return { ok: true, sandboxId: id, cleanedUp: true, ...(savedSnapshot ? { savedSnapshot } : {}) };
    } catch (err) {
      const failedStep = err instanceof StepError ? err.step : "unknown";
      const reason = errText(err);
      log(`[smoke] FAIL at ${failedStep}: ${reason}`);
      const cleanedUp = await cleanup();
      reportSnapshot();
      return { ok: false, sandboxId, failedStep, reason, cleanedUp, ...(savedSnapshot ? { savedSnapshot } : {}) };
    }
  };

  return { done: run(), cleanup };
}
