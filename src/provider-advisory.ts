/**
 * VMs refresh their provider CLIs to the latest release on every boot and wake (provision-base.sh,
 * T3_UPDATE_PROVIDER_CLIS). A "behind latest" advisory from a VM is therefore stale: it was checked
 * before the background refresh finished, or it is the cached view of a parked VM. Clients would
 * keep nagging to update, and the update button has no VM to run on while none is live. Reports
 * such providers at the latest version, as the next VM will run; other providers pass through untouched.
 */
export function maskSelfUpdatingAdvisories(providers: unknown): unknown {
  if (!Array.isArray(providers)) return providers;
  let changed = false;
  const out = providers.map((raw) => {
    if (!raw || typeof raw !== "object") return raw;
    const p = raw as Record<string, unknown>;
    const adv = p.versionAdvisory as Record<string, unknown> | undefined;
    if (!adv || typeof adv !== "object" || adv.status !== "behind_latest") return raw;
    changed = true;
    return {
      ...p,
      ...(typeof adv.latestVersion === "string" ? { version: adv.latestVersion } : {}),
      versionAdvisory: {
        ...adv,
        status: "current",
        currentVersion: adv.latestVersion ?? adv.currentVersion ?? null,
        updateCommand: null,
        canUpdate: false,
        message: null,
      },
    };
  });
  return changed ? out : providers;
}
