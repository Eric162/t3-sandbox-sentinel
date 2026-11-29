import type { SentinelConfig } from "./config.ts";
import { hasCapability, isLiveSandboxState, type SandboxProvider } from "./providers/types.ts";

/**
 * Live smoke run of a sandbox provider through the same calls the Hub makes for one chat:
 * create (waits until the VM is up) -> info -> exec -> sleep (pause) -> resume -> exec -> delete.
 * Driven by `scripts/boat-api-smoke.ts` against the real Boat API; kept here so it is typechecked and tested.
 */

/** Smallest Boat machine type (2 vCPU / 4 GB). */
export const SMOKE_DEFAULT_SIZE = "default";

export interface SmokeArgs {
  snapshot?: string;
  size: string;
}

export function parseSmokeArgs(argv: string[]): SmokeArgs {
  const out: SmokeArgs = { size: SMOKE_DEFAULT_SIZE };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const value = (): string => {
      const v = argv[++i];
      if (!v || v.startsWith("--")) throw new Error(`${arg} needs a value`);
      return v;
    };
    if (arg === "--snapshot") out.snapshot = value();
    else if (arg === "--size") out.size = value();
    else throw new Error(`Unknown argument "${arg}" (usage: [--snapshot <name>] [--size <type>])`);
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
    log(`[smoke] ${name.padEnd(13)} ${describe(value)}  (${Date.now() - started} ms)`);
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
      await step("exec", () => execSmoke("exec", id), (v) => `state=${v.state} exit=0 ${v.out}`);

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
      return { ok: true, sandboxId: id, cleanedUp: true };
    } catch (err) {
      const failedStep = err instanceof StepError ? err.step : "unknown";
      const reason = errText(err);
      log(`[smoke] FAIL at ${failedStep}: ${reason}`);
      const cleanedUp = await cleanup();
      return { ok: false, sandboxId, failedStep, reason, cleanedUp };
    }
  };

  return { done: run(), cleanup };
}
