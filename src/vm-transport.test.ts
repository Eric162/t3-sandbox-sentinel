import { describe, expect, test } from "bun:test";
import { mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { loadConfig, vmFacingHosts, vmFacingUrl } from "./config.ts";
import { buildVmMcpServersManifest } from "./mcp-proxy.ts";

const yaml = (extra: string) => `
domain: t3e.test
controlHost: ctrl.t3e.test
controlSecret: test-secret-0123456789abcdef
listenPort: 8787
stateDir: ./data
llmProxy:
  host: llm.t3e.test
  upstreamUrl: http://127.0.0.1:8317
  upstreamApiKey: k
hub:
  host: hub.localhost
  label: Local
  maxSandboxes: 2
wakePolicy: manual
slots: []
projects: {}
${extra}
`;
const load = (extra: string) => {
  const dir = mkdtempSync(join(tmpdir(), "t3s-vmtransport-"));
  writeFileSync(join(dir, "sentinel.yaml"), yaml(extra));
  return loadConfig(join(dir, "sentinel.yaml"));
};

describe("vmTransport", () => {
  test("default: VMs use public HTTPS", () => {
    const cfg = load("");
    expect(cfg.vmTransport).toBeUndefined();
    expect(vmFacingUrl(cfg, "llm.t3e.test")).toBe("https://llm.t3e.test");
  });

  test("tailcat: VMs use the local forward with Sentinel's hostnames", () => {
    const cfg = load("vmTransport:\n  type: tailcat\n  hubAddr: tcABC\n");
    expect(cfg.vmTransport).toEqual({ type: "tailcat", hubAddr: "tcABC", localPort: 18787, hubPort: 8787 });
    expect(vmFacingUrl(cfg, cfg.controlHost)).toBe("http://ctrl.t3e.test:18787");
    expect(vmFacingHosts(cfg)).toEqual(["ctrl.t3e.test", "llm.t3e.test"]);
    expect(buildVmMcpServersManifest({ host: "mcp.t3e.test", servers: { a: { url: "https://x" } } }, "t", vmFacingUrl(cfg, "mcp.t3e.test"))[0]!.url).toBe(
      "http://mcp.t3e.test:18787/a",
    );
  });

  test("unknown transport is rejected", () => {
    expect(() => load("vmTransport:\n  type: carrier-pigeon\n")).toThrow("vmTransport.type");
  });
});

describe("codex via the LLM proxy", () => {
  test("config.toml points Codex at the proxy with the VM's token", async () => {
    const { codexProxyConfigToml } = await import("./codex-config.ts");
    const toml = codexProxyConfigToml("http://llm.t3e.test:18787/", "t3llm_abc");
    expect(toml).toContain('model_provider = "t3s"');
    expect(toml).toContain('base_url = "http://llm.t3e.test:18787/v1"');
    expect(toml).toContain('wire_api = "responses"');
    expect(toml).toContain('experimental_bearer_token = "t3llm_abc"');
  });

  test("llmProxy.codex is opt-in", () => {
    expect(load("").llmProxy?.codex).toBeUndefined();
    expect(load("").llmProxy).toBeDefined();
  });
});

describe("hub fallback providers", () => {
  test("every model carries the capabilities key the client requires", async () => {
    const { fallbackProvider } = await import("./hub.ts");
    const p = fallbackProvider("codex", [{ slug: "gpt-5.5", name: "GPT-5.5" }]) as { models: Record<string, unknown>[] };
    expect(p.models.every((m) => "capabilities" in m)).toBe(true);
  });
});

describe("Claude settings through the VM transport", () => {
  test("llmProxyUrl overrides the public https URL", async () => {
    const { buildClaudeSettingsJson } = await import("./lifecycle.ts");
    const env = (json: string | null) => JSON.parse(json!).env as Record<string, string>;
    expect(env(buildClaudeSettingsJson({ llmProxyHost: "llm.t3e.test", llmProxyUrl: "http://llm.t3e.test:18787", llmToken: "t" })).ANTHROPIC_BASE_URL).toBe("http://llm.t3e.test:18787");
    expect(env(buildClaudeSettingsJson({ llmProxyHost: "llm.t3e.test", llmToken: "t" })).ANTHROPIC_BASE_URL).toBe("https://llm.t3e.test");
  });
});
