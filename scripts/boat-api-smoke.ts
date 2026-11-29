#!/usr/bin/env bun
/**
 * Live smoke test of the boat-api provider against the real Boat API, with one throwaway VM, through every
 * provider call the Hub makes: create -> info -> list -> exec -> upload to ~/, a relative path, /tmp,
 * /dev/shm and /opt (each read back with exec) -> download (home and /opt) -> exposePort on a tiny HTTP
 * server (with `boat.hostVisibility`) -> listSnapshots -> pause -> info -> resume -> exec -> uploaded file
 * survived -> [saveSnapshot] -> delete -> confirm gone.
 *
 *   SENTINEL_CONFIG=/path/to/sentinel.yaml bun run scripts/boat-api-smoke.ts [--snapshot <name>] [--size <type>] [--with-snapshot]
 *
 * `--with-snapshot` also saves a snapshot named like the VM. The provider cannot delete snapshots, so
 * its name is printed for removal by hand.
 *
 * The config must use `provider.type: boat-api`. Auth is built exactly like `serve` (Sign in with Boat
 * tokens in `<stateDir>/boat-oauth.json`, refreshed and written back as needed, or `provider.apiKey`).
 * Never opens `state.json` and never prints tokens. The VM is named `smoke-boat-api-<time>` (outside
 * `boat.sandboxPrefix`, so the production reaper leaves it alone) and is deleted on success, on failure
 * and on SIGINT/SIGTERM; if that delete fails, its id is printed for a human to remove.
 */
import { parseSmokeArgs, smokeConfigRefusal, smokeSandboxName, startBoatApiSmoke } from "../src/boat-api-smoke.ts";
import { createBoatOAuthManagerFromConfig } from "../src/boat-oauth.ts";
import { loadConfig } from "../src/config.ts";
import { createSandboxProvider } from "../src/providers/index.ts";

function fail(reason: string): never {
  console.error(`[smoke] FAIL at setup: ${reason}`);
  process.exit(1);
}

async function main(): Promise<number> {
  let args;
  try {
    args = parseSmokeArgs(process.argv.slice(2));
  } catch (err) {
    fail(err instanceof Error ? err.message : String(err));
  }
  let config;
  try {
    config = loadConfig();
  } catch (err) {
    fail(`cannot load config: ${err instanceof Error ? err.message : String(err)}`);
  }
  const prov = config.provider;
  if (prov?.type !== "boat-api") fail(smokeConfigRefusal(config) ?? "provider is not boat-api");

  const boatOAuth = createBoatOAuthManagerFromConfig(config);
  if (!boatOAuth?.isConnected() && !prov.apiKey) {
    fail("no Boat credentials: Sign in with Boat is not connected (no boat-oauth.json) and provider.apiKey is unset");
  }
  const provider = createSandboxProvider(config, { boatOAuth });
  let name: string;
  try {
    name = smokeSandboxName(config);
  } catch (err) {
    fail(err instanceof Error ? err.message : String(err));
  }
  console.log(
    `[smoke] provider=${provider.name} auth=${boatOAuth?.isConnected() ? "oauth" : "api-key"} name=${name} size=${args.size}` +
      (args.snapshot ? ` snapshot=${args.snapshot}` : "") +
      ` visibility=${config.boat.hostVisibility ?? "private"}${args.withSnapshot ? " with-snapshot" : ""}`,
  );

  const run = startBoatApiSmoke(provider, {
    name,
    size: args.size,
    snapshot: args.snapshot,
    hostVisibility: config.boat.hostVisibility,
    withSnapshot: args.withSnapshot,
  });
  let interrupted = false;
  const onSignal = (sig: string) => {
    if (interrupted) return;
    interrupted = true;
    console.error(`[smoke] FAIL at ${sig}: interrupted; deleting the VM`);
    void run.cleanup().finally(() => process.exit(130));
  };
  process.on("SIGINT", () => onSignal("SIGINT"));
  process.on("SIGTERM", () => onSignal("SIGTERM"));

  const result = await run.done;
  if (interrupted) await new Promise(() => {}); // the signal handler exits once cleanup is done
  if (!result.cleanedUp) console.error(`[smoke] !!! VM ${result.sandboxId ?? `named ${name}`} may still exist`);
  return result.ok && result.cleanedUp ? 0 : 1;
}

// Exit explicitly: the provider's keep-alive connections would otherwise hold the process open
process.exit(await main());
