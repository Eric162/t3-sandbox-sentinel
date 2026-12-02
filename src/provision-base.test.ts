import { afterEach, describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createHash } from "node:crypto";

const SCRIPT = readFileSync(join(import.meta.dir, "..", "scripts", "provision-base.sh"), "utf8");

const cleanups: Array<() => void> = [];
afterEach(() => {
  while (cleanups.length) cleanups.pop()!();
});

/** `set -Eeuo pipefail`, the ERR trap and the path variables: the script up to its first `mkdir`. */
const preamble = SCRIPT.slice(SCRIPT.indexOf("set -Eeuo pipefail"), SCRIPT.indexOf('mkdir -p "$sentinel_dir"'));
/** The T3 install/update step, from `restart_t3=0` up to `wait_for_t3`. */
const versionStep = SCRIPT.slice(SCRIPT.indexOf("restart_t3=0"), SCRIPT.indexOf("wait_for_t3() {"));

const UPDATE_ERROR = "[19:59:10.224] ERROR (#2): CliUpdateError: Could not list t3 releases.";

/** A fake `t3` in `~/.local/bin`: `update` fails with the production error; `--version` exits with `versionExit`. */
function fakeHome(opts: { versionExit?: number; updateOk?: boolean } = {}): string {
  const home = mkdtempSync(join(tmpdir(), "t3-provision-base-"));
  cleanups.push(() => rmSync(home, { recursive: true, force: true }));
  mkdirSync(join(home, ".local", "bin"), { recursive: true });
  const t3 = join(home, ".local", "bin", "t3");
  writeFileSync(
    t3,
    [
      "#!/bin/sh",
      'case "$1" in',
      `  --version) [ -f "$HOME/updated" ] && echo "t3 v0.1.15" || echo "t3 v0.1.14"; exit ${opts.versionExit ?? 0} ;;`,
      opts.updateOk
        ? '  update) touch "$HOME/updated"; echo "updated"; exit 0 ;;'
        : `  update) echo "resolving newest release"; echo "${UPDATE_ERROR}"; exit 1 ;;`,
      "esac",
      "exit 2",
      "",
    ].join("\n"),
  );
  chmodSync(t3, 0o755);
  return home;
}

/** Runs `body` after the real preamble, from a file so `$LINENO` counts lines of that file. */
function run(home: string, body: string, env: Record<string, string> = {}) {
  const file = join(home, "provision-snippet.sh");
  const source = `${preamble}mkdir -p "$sentinel_dir"\n${body}\n`;
  writeFileSync(file, source);
  const proc = Bun.spawnSync(["bash", file], { env: { ...process.env, HOME: home, ...env } });
  return { source, exitCode: proc.exitCode, stdout: proc.stdout.toString(), stderr: proc.stderr.toString() };
}

describe("provision-base.sh t3 update", () => {
  const step = `${versionStep}echo "restart=$restart_t3"`;

  test("a failed `t3 update` on a wake keeps the working t3 and shows the end of update.log", () => {
    const home = fakeHome();
    const r = run(home, step, { T3_VERSION: "latest", BAKE_CLEAN: "0" });
    expect(r.exitCode).toBe(0);
    expect(r.stdout.trim()).toBe("restart=0");
    expect(r.stderr).toContain("[provision] warning: t3 update failed; keeping t3 v0.1.14");
    expect(r.stderr).toContain(UPDATE_ERROR);
    expect(r.stderr).not.toContain("unexpected failure");
    expect(readFileSync(join(home, ".t3-sentinel", "update.log"), "utf8")).toContain(UPDATE_ERROR);
  });

  test("a bake fails loudly on a failed `t3 update`, with the end of update.log", () => {
    const home = fakeHome();
    const r = run(home, step, { T3_VERSION: "latest", BAKE_CLEAN: "1" });
    expect(r.exitCode).toBe(1);
    expect(r.stdout).toBe("");
    expect(r.stderr).toContain("[provision] t3 update failed; end of");
    expect(r.stderr).toContain(UPDATE_ERROR);
    expect(r.stderr).not.toContain("unexpected failure");
  });

  test("a wake fails when the update failed and the installed t3 no longer runs", () => {
    const home = fakeHome({ versionExit: 1 });
    const r = run(home, step, { T3_VERSION: "latest", BAKE_CLEAN: "0" });
    expect(r.exitCode).toBe(1);
    expect(r.stderr).toContain("[provision] t3 update failed; end of");
    expect(r.stderr).toContain(UPDATE_ERROR);
  });

  test("a successful update to a new version restarts T3 quietly", () => {
    const home = fakeHome({ updateOk: true });
    const r = run(home, step, { T3_VERSION: "latest", BAKE_CLEAN: "0" });
    expect(r.exitCode).toBe(0);
    expect(r.stdout.trim()).toBe("restart=1");
    expect(r.stderr).toBe("");
  });

  test("T3_SKIP_LATEST_UPDATE=1 skips t3 update on snapshot VM boot, but never during a bake", () => {
    const home = fakeHome({ updateOk: false });
    const bootRes = run(home, step, { T3_VERSION: "latest", BAKE_CLEAN: "0", T3_SKIP_LATEST_UPDATE: "1" });
    expect(bootRes.exitCode).toBe(0);
    expect(bootRes.stdout.trim()).toBe("restart=0");
    expect(bootRes.stderr).toBe("");

    const bakeRes = run(home, step, { T3_VERSION: "latest", BAKE_CLEAN: "1", T3_SKIP_LATEST_UPDATE: "1" });
    expect(bakeRes.exitCode).toBe(1);
    expect(bakeRes.stderr).toContain("[provision] t3 update failed");
  });
});

describe("provision-base.sh ERR trap", () => {
  test("an unexpected failure prints its line, exit status and command to stderr", () => {
    const home = fakeHome();
    const r = run(home, 'cat "$HOME/no-such-file" >/dev/null 2>&1\necho unreachable');
    const line = r.source.split("\n").findIndex((l) => l.startsWith('cat "$HOME/no-such-file"')) + 1;
    expect(r.exitCode).toBe(1);
    expect(r.stdout).toBe("");
    // bash re-prints the command (`>/dev/null` becomes `> /dev/null`), so only its start is compared
    expect(r.stderr.trim()).toStartWith(`[provision] unexpected failure (exit 1) at line ${line}: cat "$HOME/no-such-file"`);
    expect(r.stderr.trim().split("\n")).toHaveLength(1);
  });

  test("handled failures and failing command substitutions stay quiet; a failure inside a function reports once", () => {
    const home = fakeHome();
    const r = run(
      home,
      [
        "false || true",
        "if false; then :; fi",
        'x="$(false || true)"',
        "f() { false; echo f-continued; }",
        "if f; then :; fi",
        "g() { local v; v=\"$(exit 3)\"; echo never; }",
        "g",
      ].join("\n"),
    );
    const line = r.source.split("\n").findIndex((l) => l.startsWith("g() {")) + 1;
    expect(r.exitCode).toBe(3);
    expect(r.stdout.trim()).toBe("f-continued");
    expect(r.stderr.trim().split("\n")).toEqual([`[provision] unexpected failure (exit 3) at line ${line}: v="$(exit 3)"`]);
  });

  test("a multi-line command is reported by its first line only", () => {
    const home = fakeHome();
    const r = run(home, "bash -c 'exit 4\n# second line of a long inline script'");
    expect(r.exitCode).toBe(4);
    expect(r.stderr.trim()).toMatch(/^\[provision\] unexpected failure \(exit 4\) at line \d+: bash -c 'exit 4$/);
  });

  test("the whole script still parses", () => {
    const proc = Bun.spawnSync(["bash", "-n", join(import.meta.dir, "..", "scripts", "provision-base.sh")]);
    expect(proc.stderr.toString()).toBe("");
    expect(proc.exitCode).toBe(0);
  });
});

describe("provision-base.sh BAKE_FAST=1", () => {
  test("skips t3 serve and wipes userdata while keeping provider caches when T3 version already matches", () => {
    const home = fakeHome();
    const userdataDir = join(home, ".t3", "userdata");
    const cachesDir = join(home, ".t3", "caches");
    const syncCacheDir = join(home, ".t3-sentinel", "sync-cache");
    mkdirSync(userdataDir, { recursive: true });
    mkdirSync(cachesDir, { recursive: true });
    mkdirSync(join(syncCacheDir, "files"), { recursive: true });
    writeFileSync(join(userdataDir, "statev2.sqlite"), "stale-db");
    writeFileSync(join(userdataDir, "settings.json"), "{}");
    writeFileSync(join(cachesDir, "acp-auth-devin.json"), "secret");
    writeFileSync(join(cachesDir, "antigravity.json"), JSON.stringify({ installed: true }));
    writeFileSync(join(syncCacheDir, "root-hash"), "sync-cache-hash\n");
    writeFileSync(join(syncCacheDir, "materialize.sh"), "#!/bin/sh\nexit 0\n");

    // Run the full script in supervisor mode: if BAKE_FAST were bypassed, `t3 service install` or `wait_for_t3` would fail
    const proc = Bun.spawnSync(["bash", join(import.meta.dir, "..", "scripts", "provision-base.sh")], {
      env: {
        ...process.env,
        HOME: home,
        T3_SENTINEL_SUPERVISOR: "1",
        BAKE_CLEAN: "1",
        BAKE_FAST: "1",
        T3_VERSION: "0.1.14",
        T3_CHANNEL: "stable",
      },
    });
    expect(proc.exitCode).toBe(0);
    const lastLine = proc.stdout.toString().trim().split("\n").at(-1) ?? "";
    expect(JSON.parse(lastLine)).toEqual({ t3Version: "t3 v0.1.14", cleaned: true, fast: true });
    expect(Bun.file(join(userdataDir, "statev2.sqlite")).size).toBe(0);
    expect(Bun.file(join(cachesDir, "acp-auth-devin.json")).size).toBe(0);
    expect(readFileSync(join(cachesDir, "antigravity.json"), "utf8")).toContain('"installed":true');
    expect(readFileSync(join(syncCacheDir, "root-hash"), "utf8")).toBe("sync-cache-hash\n");
    expect(existsSync(join(syncCacheDir, "materialize.sh"))).toBe(true);
  });
});

describe("provision-base.sh klav-forward install", () => {
  const installStep = SCRIPT.slice(SCRIPT.indexOf("# --- klav-forward install/verify"), SCRIPT.indexOf("# Pick the service manager"));

  function fakeDownloadHome(binaryText: string): { home: string; sha: string } {
    const home = mkdtempSync(join(tmpdir(), "t3-provision-klav-forward-"));
    cleanups.push(() => rmSync(home, { recursive: true, force: true }));
    mkdirSync(join(home, "bin"), { recursive: true });
    mkdirSync(join(home, ".t3-sentinel"), { recursive: true });
    writeFileSync(join(home, "payload"), binaryText);
    const sha = createHash("sha256").update(binaryText).digest("hex");
    const curl = join(home, "bin", "curl");
    writeFileSync(
      curl,
      `#!/bin/sh
out=""
while [ $# -gt 0 ]; do
  if [ "$1" = "-o" ]; then out="$2"; shift 2; continue; fi
  shift
done
cp "$HOME/payload" "$out"
`,
    );
    chmodSync(curl, 0o755);
    const sha256sum = join(home, "bin", "sha256sum");
    writeFileSync(sha256sum, '#!/bin/sh\nshasum -a 256 "$@"\n');
    chmodSync(sha256sum, 0o755);
    const sudo = join(home, "bin", "sudo");
    writeFileSync(
      sudo,
      `#!/bin/sh
# install -m 0755 -o root -g root <src> /usr/local/bin/klav-forward, redirected into the fake home
src="$9"
mkdir -p "$HOME/bin"
cp "$src" "$HOME/bin/klav-forward"
chmod 755 "$HOME/bin/klav-forward"
`,
    );
    chmodSync(sudo, 0o755);
    return { home, sha };
  }

  function runInstall(home: string, env: Record<string, string>) {
    const file = join(home, "install-snippet.sh");
    writeFileSync(
      file,
      `set -Eeuo pipefail
BAKE_CLEAN="\${BAKE_CLEAN:-0}"
sentinel_dir="$HOME/.t3-sentinel"
${installStep}
`,
    );
    const proc = Bun.spawnSync(["bash", file], {
      env: { ...process.env, HOME: home, PATH: `${join(home, "bin")}:/usr/bin:/bin`, ...env },
    });
    return { exitCode: proc.exitCode, stdout: proc.stdout.toString(), stderr: proc.stderr.toString() };
  }

  const binary = '#!/bin/sh\nif [ "$1" = "--version" ]; then echo "klav-forward 0.1.0-test"; exit 0; fi\nexit 0\n';

  test("downloads, verifies the exact SHA-256, installs and logs klav-forward --version", () => {
    const { home, sha } = fakeDownloadHome(binary);
    const r = runInstall(home, {
      BAKE_CLEAN: "1",
      KLAV_PROXY_MODE: "1",
      KLAV_FORWARDER_URL: "https://downloads.klav.dev/klav-forward",
      KLAV_FORWARDER_SHA256: sha,
    });
    expect(r.exitCode).toBe(0);
    expect(r.stderr).toContain("SHA-256 verified and installed");
    expect(r.stderr).toContain("klav-forward version: klav-forward 0.1.0-test");
    expect(readFileSync(join(home, "bin", "klav-forward"), "utf8")).toBe(binary);
  });

  test("refuses a SHA-256 mismatch before installation", () => {
    const { home } = fakeDownloadHome(binary);
    const r = runInstall(home, {
      BAKE_CLEAN: "1",
      KLAV_PROXY_MODE: "1",
      KLAV_FORWARDER_URL: "https://downloads.klav.dev/klav-forward",
      KLAV_FORWARDER_SHA256: "0".repeat(64),
    });
    expect(r.exitCode).toBe(1);
    expect(r.stderr).toContain("SHA-256 mismatch");
    expect(existsSync(join(home, "bin", "klav-forward"))).toBe(false);
  });

  test("proxy mode without a forwarder binary or download config fails clearly", () => {
    const { home } = fakeDownloadHome(binary);
    const r = runInstall(home, { BAKE_CLEAN: "1", KLAV_PROXY_MODE: "1" });
    expect(r.exitCode).toBe(1);
    expect(r.stderr).toContain("configure klav.forwardBinaryPath or klav.forwarderUrl + klav.forwarderSha256");
  });
});

describe("provision-base.sh t3 settings merge", () => {
  const settingsMergeStep = SCRIPT.slice(
    SCRIPT.indexOf("# Merge optional T3 settings template"),
    SCRIPT.indexOf("# Register zero-trust Sentinel MCP proxy servers"),
  );

  test("merges mcpServers and providerInstances by key instead of replacing either object", () => {
    const home = fakeHome();
    const userdataDir = join(home, ".t3", "userdata");
    const sentinelDir = join(home, ".t3-sentinel");
    mkdirSync(userdataDir, { recursive: true });
    mkdirSync(sentinelDir, { recursive: true });
    writeFileSync(
      join(userdataDir, "settings.json"),
      JSON.stringify({
        providerInstances: {
          existing: { driver: "codex", enabled: true },
          shared: { driver: "opencode", enabled: true },
        },
        mcpServers: {
          "user-server": { command: "user-mcp" },
          shared: { command: "old-shared-mcp" },
        },
        userSetting: true,
      }),
    );
    writeFileSync(
      join(sentinelDir, "t3-settings.json"),
      JSON.stringify({
        providerInstances: {
          added: { driver: "acpRegistry", enabled: true },
          shared: { driver: "opencode", enabled: false },
        },
        mcpServers: {
          "template-server": { url: "https://mcp.example.com/mcp" },
          shared: { command: "new-shared-mcp" },
        },
        defaultRuntimeMode: "full-access",
      }),
    );

    const r = run(home, settingsMergeStep);
    expect(r.exitCode).toBe(0);
    expect(r.stderr).toBe("");

    const merged = JSON.parse(readFileSync(join(userdataDir, "settings.json"), "utf8"));
    expect(merged.providerInstances).toEqual({
      existing: { driver: "codex", enabled: true },
      shared: { driver: "opencode", enabled: false },
      added: { driver: "acpRegistry", enabled: true },
    });
    expect(merged.mcpServers).toEqual({
      "user-server": { command: "user-mcp" },
      shared: { command: "new-shared-mcp" },
      "template-server": { url: "https://mcp.example.com/mcp" },
    });
    expect(merged.userSetting).toBe(true);
    expect(merged.defaultRuntimeMode).toBe("full-access");
    expect(merged.linkedEnvironmentsEnabled).toBe(true);
    expect(existsSync(join(sentinelDir, "t3-settings.json"))).toBe(false);
  });
});

describe("t3_keep_newer (a woken VM is never downgraded)", () => {
  const fn = SCRIPT.slice(SCRIPT.indexOf("t3_keep_newer() {"), SCRIPT.indexOf("\n}\n", SCRIPT.indexOf("t3_keep_newer() {")) + 3);
  const keeps = (installed: string, want: string, noDowngrade = "1") => {
    const dir = mkdtempSync(join(tmpdir(), "t3-keep-newer-"));
    const file = join(dir, "check.sh");
    writeFileSync(file, `${fn}\ninstalled_ver="$1"; T3_VERSION="$2"; T3_NO_DOWNGRADE="$3"\nt3_keep_newer\n`);
    const res = Bun.spawnSync(["bash", file, installed, want, noDowngrade]);
    rmSync(dir, { recursive: true, force: true });
    return res.exitCode === 0;
  };

  test("keeps a newer nightly instead of reinstalling an older one", () => {
    expect(keeps("t3 v0.1.14-nightly.20261202.5597", "0.1.14-nightly.20261130.5492")).toBe(true);
    expect(keeps("t3 v0.1.15", "0.1.14-nightly.20261202.5597")).toBe(true);
  });
  test("upgrades an older or different install, and ignores the guard when not waking", () => {
    expect(keeps("t3 v0.1.14-nightly.20261130.5492", "0.1.14-nightly.20261202.5597")).toBe(false);
    expect(keeps("t3 v0.1.14-nightly.20261202.5597", "0.1.14-nightly.20261202.5597")).toBe(false);
    expect(keeps("t3 v0.1.14-nightly.20261202.5597", "0.1.14-nightly.20261130.5492", "0")).toBe(false);
    expect(keeps("", "0.1.14")).toBe(false);
  });
});
