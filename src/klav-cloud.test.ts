import { describe, expect, test } from "bun:test";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createHash } from "node:crypto";
import { loadConfig, resolveKlavLlmRouting } from "./config.ts";
import { formatKlavCommandFailure, KlavCliProvider, redactKlavSecrets, type KlavSandboxTransport } from "./klav.ts";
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

function writeFakeKlav(dir: string, failureJson?: string): { bin: string; argsFile: string } {
  const bin = join(dir, "klav");
  const argsFile = join(dir, "args");
  const failure = failureJson ? `printf '%s\\n' '${failureJson.replace(/'/g, `'\''`)}'\nexit 1` : "printf '%s\\n' '{\"sandbox_id\":\"sb-test\",\"setup\":[\"klav-forward down --if-other-package\",\"klav-forward up --daemon\",\"eval \\\"$(klav-forward env)\\\"\"]}'";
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
