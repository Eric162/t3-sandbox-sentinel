import { describe, expect, test } from "bun:test";
import { maskSelfUpdatingAdvisories } from "./provider-advisory.ts";

const behind = {
  instanceId: "codex",
  version: "0.171.0",
  versionAdvisory: { status: "behind_latest", currentVersion: "0.171.0", latestVersion: "0.172.0", updateCommand: "npm i -g x", canUpdate: true, checkedAt: null, message: "Install the update now" },
};

describe("maskSelfUpdatingAdvisories", () => {
  test("reports behind_latest as current at the latest version", () => {
    const [p] = maskSelfUpdatingAdvisories([behind]) as (typeof behind)[];
    expect(p!.version).toBe("0.172.0");
    expect(p!.versionAdvisory).toMatchObject({ status: "current", currentVersion: "0.172.0", canUpdate: false, updateCommand: null, message: null });
  });
  test("leaves other providers and non-arrays alone", () => {
    const list = [{ instanceId: "claudeAgent", versionAdvisory: { status: "current" } }, { instanceId: "cursor" }];
    expect(maskSelfUpdatingAdvisories(list)).toBe(list);
    expect(maskSelfUpdatingAdvisories(undefined)).toBeUndefined();
  });
});
