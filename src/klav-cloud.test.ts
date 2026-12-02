import { describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createHash } from "node:crypto";
import { loadConfig, resolveKlavLlmRouting } from "./config.ts";
import {
  buildKlavT3McpMergeCommand,
  formatKlavCommandFailure,
  KlavCliProvider,
  klavT3McpServersFromSetup,
  redactKlavSecrets,
  type KlavSandboxTransport,
  type KlavT3McpServerEntry,
} from "./klav.ts";
import { buildClaudeSettingsJson } from "./lifecycle.ts";
import { buildAutoProjectConfig } from "./state.ts";
import { hubT3VersionWarning } from "./index.ts";

function tempDir(prefix: string): string {
  return mkdtempSync(join(tmpdir(), prefix));
}

function writeConfig(dir: string, klavYaml: string, extraProjectKlav = ""): string {
  const path = join(dir, "sentinel.yaml");
  writeFileSync(
    path,
    `domain: example.com
controlSecret: test-secret
hub:
  host: boat.example.com
slots: []
${klavYaml}
projects:
  app:
    snapshot: env-app
    workdir: /home/user/app
${extraProjectKlav}
`,
  );
  return path;
}

const baseKlav = `klav:
  mode: proxy
  issuerHome: ./issuer
  issuerAgent: sandbox-issuer
`;

describe("Klav Cloud proxy configuration", () => {
  test("proxy mode is valid without proxyPort or any Tailscale configuration", () => {
    const dir = tempDir("t3-klav-config-");
    try {
      const cfg = loadConfig(writeConfig(dir, baseKlav));
      expect(cfg.klav?.mode).toBe("proxy");
      expect(cfg.klav?.proxyPort).toBeUndefined();
      expect(cfg.klav?.tailscaleOauthFile).toBeUndefined();
      expect(cfg.klav?.tailnetUpScriptPath).toBeUndefined();
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("forwarderUrl and forwarderSha256 are required together and validated", () => {
    const dir = tempDir("t3-klav-config-");
    try {
      const sha = "a".repeat(64);
      const good = `${baseKlav}  forwarderUrl: https://downloads.klav.dev/klav-forward\n  forwarderSha256: ${sha}\n`;
      const cfg = loadConfig(writeConfig(dir, good));
      expect(cfg.klav?.forwarderUrl).toBe("https://downloads.klav.dev/klav-forward");
      expect(cfg.klav?.forwarderSha256).toBe(sha);

      for (const yaml of [
        `${baseKlav}  forwarderUrl: https://downloads.klav.dev/klav-forward\n`,
        `${baseKlav}  forwarderUrl: http://downloads.klav.dev/klav-forward\n  forwarderSha256: ${sha}\n`,
        `${baseKlav}  forwarderUrl: https://downloads.klav.dev/klav-forward\n  forwarderSha256: abc\n`,
      ]) {
        expect(() => loadConfig(writeConfig(dir, yaml))).toThrow();
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("LLM profile names use Klav's safe profile alphabet", () => {
    const dir = tempDir("t3-klav-config-");
    try {
      const yaml = `${baseKlav}  anthropicProfile: Cliproxy\n`;
      expect(() => loadConfig(writeConfig(dir, yaml))).toThrow(/valid Klav profile name/);
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("project LLM profiles override top-level defaults and are auto-included in sandbox profiles", () => {
    const routing = resolveKlavLlmRouting(
      { anthropicProfile: "cliproxy", openaiProfile: "openai" },
      { profiles: ["github"], anthropicProfile: "anthropic" },
    );
    expect(routing.anthropicProfile).toBe("anthropic");
    expect(routing.openaiProfile).toBe("openai");
    expect(routing.profiles).toEqual(["github", "anthropic", "openai"]);
  });

  test("dynamic projects accept and validate LLM profile names", () => {
    const { project } = buildAutoProjectConfig({
      repo: "o/r",
      klavProfiles: ["github"],
      klavAnthropicProfile: "cliproxy",
      klavOpenaiProfile: "openai",
    });
    expect(project.klav).toMatchObject({ profiles: ["github"], anthropicProfile: "cliproxy", openaiProfile: "openai" });
    const llmOnly = buildAutoProjectConfig({ repo: "o/r", klavAnthropicProfile: "cliproxy" });
    expect(llmOnly.project.klav).toEqual({ anthropicProfile: "cliproxy" });
    expect(() =>
      buildAutoProjectConfig({ repo: "o/r", klavProfiles: ["github"], klavAnthropicProfile: "Bad_Profile" }),
    ).toThrow(/valid Klav profile name/);
    expect(() => buildAutoProjectConfig({ repo: "o/r", klavProfiles: ["Bad_Profile"] })).toThrow(/valid Klav profile name/);
  });
});

describe("Klav structured errors", () => {
  test("parses error/message/next, redacts sandbox packages, and adds hosted-proxy guidance", () => {
    const secret = "ksb1_secret-package-material";
    const err = formatKlavCommandFailure(
      "sandbox start",
      1,
      `${JSON.stringify({ error: "klav_proxy_unreachable", message: `Klav Cloud channel at proxy.klav.dev is unreachable ${secret}`, next: `relink the issuer ${secret}` })}\n`,
      "",
    );
    expect(err.klavError).toBe("klav_proxy_unreachable");
    expect(err.next).not.toContain(secret);
    expect(err.message).toContain("klav_proxy_unreachable");
    expect(err.message).toContain("Next: relink the issuer ksb1_[redacted]");
    expect(err.message).toContain("hosted proxy was reset");
    expect(err.message).not.toContain(secret);
  });

  test("plain stderr fallback is redacted too", () => {
    const err = formatKlavCommandFailure("sandbox stop", 5, "", "failed with ksb1_fallback-material");
    expect(err.message).toContain("ksb1_[redacted]");
    expect(err.message).not.toContain("ksb1_fallback-material");
    expect(redactKlavSecrets("x ksb1_a-b.c_d~e y")).toBe("x ksb1_[redacted] y");
  });
});

describe("Claude and OpenAI profile wiring", () => {
  test("llmProxy wins over klav.anthropicProfile deterministically", () => {
    const json = buildClaudeSettingsJson({ llmProxyHost: "boat-llm.example.com", llmToken: "t3llm_test", klavAnthropicProfile: "cliproxy" });
    const parsed = JSON.parse(json!);
    expect(parsed.env.ANTHROPIC_BASE_URL).toBe("https://boat-llm.example.com");
    expect(parsed.env.ANTHROPIC_AUTH_TOKEN).toBe("t3llm_test");
  });

  test("klav anthropicProfile writes the local forwarder URL and placeholder token", () => {
    const json = buildClaudeSettingsJson({ klavAnthropicProfile: "cliproxy" });
    const parsed = JSON.parse(json!);
    expect(parsed.env.ANTHROPIC_BASE_URL).toBe("http://127.0.0.1:8790/cliproxy");
    expect(parsed.env.ANTHROPIC_AUTH_TOKEN).toBe("klav-placeholder");
    expect(parsed.skipDangerousModePermissionPrompt).toBe(true);
  });

  test("hub startup warning is only for t3.version latest", () => {
    const base = { hub: { host: "boat.example.com" }, t3: { version: "latest" } } as never;
    expect(hubT3VersionWarning(base)).toContain("Pin an exact T3 version");
    expect(hubT3VersionWarning({ hub: { host: "boat.example.com" }, t3: { version: "0.1.15" } } as never)).toBeNull();
    expect(hubT3VersionWarning({ t3: { version: "latest" } } as never)).toBeNull();
  });
});

const KLAV_BASE_SETUP = [
  "klav-forward down --if-other-package",
  "klav-forward up --daemon",
  'eval "$(klav-forward env)"',
];
const MAPLE_CLAUDE_SETUP =
  'if command -v claude >/dev/null 2>&1; then claude mcp remove --scope user maple >/dev/null 2>&1 || true; claude mcp add --transport http --scope user maple "$KLAV_FORWARD_MAPLE_URL/mcp" --header "Authorization: Bearer klav-placeholder"; fi';
const MAPLE_CODEX_SETUP = 'if command -v codex >/dev/null 2>&1; then codex mcp add maple --url "$KLAV_FORWARD_MAPLE_URL/mcp"; fi';
const SANDBOX_CLAUDE_SETUP =
  'if command -v claude >/dev/null 2>&1; then claude mcp remove --scope user klav-sandbox >/dev/null 2>&1 || true; claude mcp add --scope user klav-sandbox -- klav-forward mcp; fi';
const SANDBOX_CODEX_SETUP = 'if command -v codex >/dev/null 2>&1; then codex mcp add klav-sandbox -- klav-forward mcp; fi';
const KLAV_SANDBOX_ENTRY = { command: "klav-forward", args: ["mcp"] };
const MAPLE_T3_ENTRY = {
  url: "http://127.0.0.1:8790/maple/mcp",
  headers: { Authorization: "Bearer klav-placeholder" },
};

describe("Klav T3 MCP server entries", () => {
  test("builds klav-sandbox and loopback MCP profile entries from klav sandbox start setup lines", () => {
    const linearClaudeSetup =
      'if command -v claude >/dev/null 2>&1; then claude mcp remove --scope user linear-dev >/dev/null 2>&1 || true; claude mcp add --transport http --scope user linear-dev "$KLAV_FORWARD_LINEAR_DEV_URL/mcp" --header "Authorization: Bearer klav-placeholder"; fi';
    const servers = klavT3McpServersFromSetup([
      ...KLAV_BASE_SETUP,
      MAPLE_CLAUDE_SETUP,
      MAPLE_CODEX_SETUP,
      linearClaudeSetup,
      SANDBOX_CLAUDE_SETUP,
      SANDBOX_CODEX_SETUP,
    ]);
    expect(servers).toEqual({
      "klav-sandbox": KLAV_SANDBOX_ENTRY,
      maple: MAPLE_T3_ENTRY,
      "linear-dev": {
        url: "http://127.0.0.1:8790/linear-dev/mcp",
        headers: { Authorization: "Bearer klav-placeholder" },
      },
    });
    expect(Object.values(servers).some((entry) => "command" in entry && entry.command === "klav")).toBe(false);
  });

  test("ignores non-loopback and unsafe MCP setup lines", () => {
    const servers = klavT3McpServersFromSetup([
      'if command -v codex >/dev/null 2>&1; then codex mcp add remote --url "https://mcp.example.com/mcp"; fi',
      'if command -v claude >/dev/null 2>&1; then claude mcp add --transport http --scope user wrong "$KLAV_FORWARD_MAPLE_URL/mcp" --header "Authorization: Bearer klav-placeholder"; fi',
      'if command -v claude >/dev/null 2>&1; then claude mcp add --transport http --scope user maple "$KLAV_FORWARD_MAPLE_URL/mcp;rm -rf /" --header "Authorization: Bearer klav-placeholder"; fi',
    ]);
    expect(servers).toEqual({ "klav-sandbox": KLAV_SANDBOX_ENTRY });
  });
});

function klavT3Paths(home: string) {
  return {
    settingsPath: join(home, ".t3", "userdata", "settings.json"),
    statePath: join(home, ".klav-forward", "t3-mcp-servers.json"),
  };
}

function runKlavT3Merge(home: string, servers: Record<string, KlavT3McpServerEntry>) {
  const { settingsPath, statePath } = klavT3Paths(home);
  const command = buildKlavT3McpMergeCommand({ settingsPath, statePath, servers });
  const proc = Bun.spawnSync(["bash", "-c", command], { env: { ...process.env } });
  return {
    settingsPath,
    statePath,
    exitCode: proc.exitCode,
    stdout: proc.stdout.toString(),
    stderr: proc.stderr.toString(),
  };
}

describe("Klav T3 settings merge", () => {
  test("atomically merges Klav entries by key, preserves user entries, and does not print secrets", () => {
    const home = tempDir("t3-klav-t3-mcp-");
    try {
      const { settingsPath } = klavT3Paths(home);
      const settingsDir = dirname(settingsPath);
      mkdirSync(settingsDir, { recursive: true });
      const userSecret = "sk-user-mcp-secret";
      writeFileSync(
        settingsPath,
        JSON.stringify({
          mcpServers: {
            "user-server": { url: "https://mcp.example.com/mcp", headers: { Authorization: `Bearer ${userSecret}` } },
            maple: { url: "http://127.0.0.1:8790/maple/old", headers: { Authorization: "Bearer klav-placeholder" } },
          },
          otherSetting: { token: userSecret },
        }),
      );

      const result = runKlavT3Merge(home, { "klav-sandbox": KLAV_SANDBOX_ENTRY, maple: MAPLE_T3_ENTRY });
      expect(result.exitCode).toBe(0);
      expect(result.stdout).toBe("");
      expect(result.stderr).not.toContain(userSecret);

      const settings = JSON.parse(readFileSync(result.settingsPath, "utf8"));
      expect(settings.mcpServers["user-server"]).toEqual({
        url: "https://mcp.example.com/mcp",
        headers: { Authorization: `Bearer ${userSecret}` },
      });
      expect(settings.mcpServers.maple).toEqual(MAPLE_T3_ENTRY);
      expect(settings.mcpServers["klav-sandbox"]).toEqual(KLAV_SANDBOX_ENTRY);
      expect(settings.otherSetting).toEqual({ token: userSecret });
      expect(statSync(result.settingsPath).mode & 0o777).toBe(0o600);
      expect(JSON.parse(readFileSync(result.statePath, "utf8"))).toEqual({ version: 1, keys: ["klav-sandbox", "maple"] });
      expect(readdirSync(settingsDir).filter((name) => name.includes(".tmp-"))).toEqual([]);
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });

  test("replaces and removes prior Klav-managed keys on reprovision while preserving user keys", () => {
    const home = tempDir("t3-klav-t3-mcp-");
    try {
      const first = runKlavT3Merge(home, {
        "klav-sandbox": KLAV_SANDBOX_ENTRY,
        maple: MAPLE_T3_ENTRY,
        linear: { url: "http://127.0.0.1:8790/linear/mcp", headers: { Authorization: "Bearer klav-placeholder" } },
        docs: { url: "http://127.0.0.1:8790/docs/mcp", headers: { Authorization: "Bearer klav-placeholder" } },
      });
      expect(first.exitCode).toBe(0);
      const firstSettings = JSON.parse(readFileSync(first.settingsPath, "utf8"));
      firstSettings.mcpServers["user-server"] = { command: "user-mcp" };
      firstSettings.mcpServers.linear = { url: "https://user-linear.example.com/mcp" };
      writeFileSync(first.settingsPath, JSON.stringify(firstSettings));

      const updatedMaple = { url: "http://127.0.0.1:8790/maple/v2/mcp", headers: { Authorization: "Bearer klav-placeholder" } };
      const second = runKlavT3Merge(home, { "klav-sandbox": KLAV_SANDBOX_ENTRY, maple: updatedMaple });
      expect(second.exitCode).toBe(0);
      const settings = JSON.parse(readFileSync(second.settingsPath, "utf8"));
      expect(settings.mcpServers.maple).toEqual(updatedMaple);
      expect(settings.mcpServers.docs).toBeUndefined();
      expect(settings.mcpServers.linear).toEqual({ url: "https://user-linear.example.com/mcp" });
      expect(settings.mcpServers["user-server"]).toEqual({ command: "user-mcp" });
      expect(JSON.parse(readFileSync(second.statePath, "utf8"))).toEqual({ version: 1, keys: ["klav-sandbox", "maple"] });
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });

  test("backs up invalid settings JSON without printing its secrets and writes a valid merged file", () => {
    const home = tempDir("t3-klav-t3-mcp-");
    try {
      const { settingsPath } = klavT3Paths(home);
      const settingsDir = dirname(settingsPath);
      mkdirSync(settingsDir, { recursive: true });
      const secret = "sk-invalid-settings-secret";
      writeFileSync(settingsPath, `{ broken json ${secret}`);

      const result = runKlavT3Merge(home, { "klav-sandbox": KLAV_SANDBOX_ENTRY, maple: MAPLE_T3_ENTRY });
      expect(result.exitCode).toBe(0);
      expect(result.stdout).toBe("");
      expect(result.stderr).toContain("not valid JSON");
      expect(result.stderr).not.toContain(secret);

      const settings = JSON.parse(readFileSync(result.settingsPath, "utf8"));
      expect(settings.mcpServers.maple).toEqual(MAPLE_T3_ENTRY);
      expect(settings.mcpServers["klav-sandbox"]).toEqual(KLAV_SANDBOX_ENTRY);
      const backups = readdirSync(settingsDir).filter((name) => name.startsWith("settings.json.invalid-"));
      expect(backups).toHaveLength(1);
      expect(readFileSync(join(settingsDir, backups[0]!), "utf8")).toContain(secret);
      expect(statSync(join(settingsDir, backups[0]!)).mode & 0o777).toBe(0o600);
      expect(statSync(result.settingsPath).mode & 0o777).toBe(0o600);
    } finally {
      rmSync(home, { recursive: true, force: true });
    }
  });
});

class RecordingTransport {
  uploads: Array<{ local: string; remote: string; content: string }> = [];
  scripts: string[] = [];
  async upload(_sandboxId: string, localPath: string, remotePath: string) {
    this.uploads.push({ local: localPath, remote: remotePath, content: readFileSync(localPath, "utf8") });
  }
  async execOk(_sandboxId: string, script: string) {
    this.scripts.push(script);
  }
}

function writeFakeKlav(
  dir: string,
  failureJson?: string,
  startedOutput: Record<string, unknown> = { sandbox_id: "sb-test", setup: KLAV_BASE_SETUP },
): { bin: string; argsFile: string } {
  const bin = join(dir, "klav");
  const argsFile = join(dir, "args");
  const failure = failureJson
    ? `printf '%s\\n' '${failureJson.replace(/'/g, `'\''`)}'\nexit 1`
    : `printf '%s' '${Buffer.from(JSON.stringify(startedOutput), "utf8").toString("base64")}' | base64 -d\nprintf '\\n'`;
  writeFileSync(
    bin,
    `#!/bin/sh
printf '%s\n' "$@" > ${JSON.stringify(argsFile)}
pkg=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--package-file" ]; then pkg="$2"; fi
  shift
done
[ -n "$pkg" ] && printf '%s' 'ksb1_FAKE_PACKAGE_MATERIAL' > "$pkg"
${failure}
`,
  );
  chmodSync(bin, 0o755);
  return { bin, argsFile };
}

const globalKlav = {
  mode: "proxy" as const,
  defaultTtl: "8h",
  defaultAllow: [],
  defaultDeny: [],
  defaultExpires: "24h",
};

describe("KlavCliProvider proxy sandbox delivery", () => {
  test("omits --proxy-port by default, auto-includes LLM profiles, writes OpenAI placeholder env, and never puts the package in shell", async () => {
    const dir = tempDir("t3-klav-cli-");
    try {
      const { bin, argsFile } = writeFakeKlav(dir);
      const provider = new KlavCliProvider({ ...globalKlav, bin, anthropicProfile: "cliproxy" });
      const boat = new RecordingTransport() as RecordingTransport & KlavSandboxTransport;
      const result = await provider.provisionForSandbox(boat, "vm1", { profiles: ["github"], openaiProfile: "openai" });
      expect(result.agentName).toBe("sb-test");

      const args = readFileSync(argsFile, "utf8").trim().split("\n");
      expect(args).not.toContain("--proxy-port");
      expect(args.filter((x) => x === "cliproxy")).toHaveLength(1);
      expect(args.filter((x) => x === "openai")).toHaveLength(1);
      expect(args).toContain("github");

      const packageUpload = boat.uploads.find((u) => u.remote === "/dev/shm/klav-sandbox.pkg")!;
      expect(packageUpload.content).toBe("ksb1_FAKE_PACKAGE_MATERIAL");
      expect(existsSync(packageUpload.local)).toBe(false);
      const script = boat.scripts.join("\n");
      expect(script).toContain('KLAV_SANDBOX="$(cat /dev/shm/klav-sandbox.pkg)"');
      expect(script).not.toContain("ksb1_FAKE_PACKAGE_MATERIAL");
      expect(script).toContain("export OPENAI_BASE_URL='http://127.0.0.1:8790/openai'");
      expect(script).toContain("export OPENAI_API_KEY='klav-placeholder'");
      expect(script).not.toContain("klav-tailnet-up");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("stages klav-sandbox and loopback MCP profiles for T3 settings without ever writing klav mcp", async () => {
    const dir = tempDir("t3-klav-cli-");
    try {
      const { bin } = writeFakeKlav(dir, undefined, {
        sandbox_id: "sb-test",
        setup: [...KLAV_BASE_SETUP, MAPLE_CLAUDE_SETUP, MAPLE_CODEX_SETUP, SANDBOX_CLAUDE_SETUP, SANDBOX_CODEX_SETUP],
      });
      const provider = new KlavCliProvider({ ...globalKlav, bin });
      const boat = new RecordingTransport() as RecordingTransport & KlavSandboxTransport;
      await provider.provisionForSandbox(boat, "vm1", { profiles: ["maple"] });

      const script = boat.scripts.join("\n");
      expect(script).toContain("KLAV_T3_MCP_SERVERS=");
      expect(script).toContain(".t3/userdata/settings.json");
      expect(script).toContain('"klav-sandbox":{"command":"klav-forward","args":["mcp"]}');
      expect(script).toContain('"maple":{"url":"http://127.0.0.1:8790/maple/mcp","headers":{"Authorization":"Bearer klav-placeholder"}}');
      expect(script).not.toContain('"command":"klav"');
      expect(script).not.toContain("klav mcp");
      expect(script).not.toContain("ksb1_FAKE_PACKAGE_MATERIAL");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("passes an explicitly configured self-hosted --proxy-port for backwards compatibility", async () => {
    const dir = tempDir("t3-klav-cli-");
    try {
      const { bin, argsFile } = writeFakeKlav(dir);
      const provider = new KlavCliProvider({ ...globalKlav, bin, proxyPort: 18790 });
      const boat = new RecordingTransport() as RecordingTransport & KlavSandboxTransport;
      await provider.provisionForSandbox(boat, "vm1", { profiles: ["github"] });
      const args = readFileSync(argsFile, "utf8").trim().split("\n");
      const idx = args.indexOf("--proxy-port");
      expect(idx).toBeGreaterThanOrEqual(0);
      expect(args[idx + 1]).toBe("18790");
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test("structured CLI failures reject without leaking package material", async () => {
    const dir = tempDir("t3-klav-cli-");
    try {
      const failure = JSON.stringify({ error: "klav_agents_paused", message: "agents are paused; package ksb1_FAKE_PACKAGE_MATERIAL", next: "resume agents in Klav" });
      const { bin } = writeFakeKlav(dir, failure);
      const provider = new KlavCliProvider({ ...globalKlav, bin });
      const boat = new RecordingTransport() as RecordingTransport & KlavSandboxTransport;
      await expect(provider.provisionForSandbox(boat, "vm1", { profiles: ["github"] })).rejects.toThrow(/klav_agents_paused/);
      try {
        await provider.provisionForSandbox(boat, "vm1", { profiles: ["github"] });
      } catch (err) {
        expect((err as Error).message).toContain("resume agents in Klav");
        expect((err as Error).message).not.toContain("ksb1_FAKE_PACKAGE_MATERIAL");
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  });
});
