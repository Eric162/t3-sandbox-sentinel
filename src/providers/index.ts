import { accessSync, constants, statSync } from "node:fs";
import type { BoatOAuthManager } from "../boat-oauth.ts";
import type { SentinelConfig } from "../config.ts";
import { BoatApiProvider } from "./boat-api.ts";
import { BoatProvider } from "./boat.ts";
import { CelestoProvider } from "./celesto.ts";
import { DaytonaProvider } from "./daytona.ts";
import { SandboxSdkProvider } from "./sandbox-sdk.ts";
import type { SandboxProvider } from "./types.ts";

export { BoatApiProvider, type BoatApiProviderOptions } from "./boat-api.ts";
export { BoatProvider } from "./boat.ts";
export { CELESTO_MISSING_KEY_MESSAGE, CelestoProvider, type CelestoProviderOptions } from "./celesto.ts";
export { DAYTONA_MISSING_KEY_MESSAGE, DaytonaProvider, type DaytonaProviderOptions } from "./daytona.ts";
export { SandboxSdkProvider, type ExternalSdkProviderLike, type SandboxSdkProviderConfig } from "./sandbox-sdk.ts";
export {
  asSandboxProvider,
  hasCapability,
  isLiveSandboxState,
  isSandboxProvider,
  LIVE_SANDBOX_STATES,
  type CreateSandboxOptions,
  type ExecResult,
  type ExposedEndpoint,
  type LegacyBoatClient,
  type ProviderCapability,
  type ResumeResult,
  type SandboxInfo,
  type SandboxProvider,
} from "./types.ts";

/** True when `path` is an existing regular file the current user can execute. */
function isExecutableFile(path: string | undefined): path is string {
  if (!path) return false;
  try {
    if (!statSync(path).isFile()) return false;
    accessSync(path, constants.X_OK);
    return true;
  } catch {
    return false;
  }
}

/**
 * Instantiate the configured sandbox backend from `sentinel.yaml`.
 * Defaults to native `BoatProvider` when `provider` is omitted (100% backwards-compatible).
 */
export function createSandboxProvider(
  config: SentinelConfig,
  opts: { boatOAuth?: BoatOAuthManager } = {},
): SandboxProvider {
  const prov = config.provider;
  if (!prov || prov.type === "boat") {
    return new BoatProvider({
      bin: config.boat.bin,
      hostVisibility: config.boat.hostVisibility,
    });
  }
  if (prov.type === "boat-api") {
    return new BoatApiProvider({
      apiKey: prov.apiKey,
      oauth: opts.boatOAuth,
      baseUrl: prov.baseUrl,
      org: prov.org,
      hostVisibility: config.boat.hostVisibility,
      // Deletes VMs created earlier by the Boat CLI, which the OAuth token is not allowed to delete
      cliFallback: isExecutableFile(config.boat.bin) ? new BoatProvider({ bin: config.boat.bin }) : undefined,
    });
  }
  if (prov.type === "sandbox-sdk") {
    return new SandboxSdkProvider({
      adapter: prov.adapter,
      options: prov.options,
      sizeMap: prov.sizeMap,
      sentinelLabel: prov.sentinelLabel,
    });
  }
  if (prov.type === "celesto") {
    return new CelestoProvider({
      apiKey: prov.apiKey,
      stateDir: config.stateDir,
      baseUrl: prov.baseUrl,
      templateId: prov.templateId,
      user: prov.user,
      sizeMap: prov.sizeMap,
    });
  }
  if (prov.type === "daytona") {
    return new DaytonaProvider({
      apiKey: prov.apiKey,
      apiUrl: prov.apiUrl,
      snapshot: prov.snapshot,
      sizeSnapshots: prov.sizeSnapshots,
      target: prov.target,
      instance: prov.instance,
    });
  }
  throw new Error(`Unsupported sandbox provider type: "${String((prov as { type?: unknown }).type)}"`);
}
