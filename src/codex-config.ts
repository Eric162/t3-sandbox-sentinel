/**
 * `~/.codex/config.toml` for a VM whose Codex should reach models through Sentinel's LLM proxy
 * (Responses API) with that VM's ephemeral token, instead of a Codex sign-in on the VM.
 */
export function codexProxyConfigToml(proxyBaseUrl: string, token: string): string {
  const q = (s: string) => JSON.stringify(s); // TOML basic strings share JSON's escaping
  return [
    "# Written by t3-boat-sentinel: Codex reaches models through the Sentinel LLM proxy.",
    'model_provider = "t3s"',
    "",
    "[model_providers.t3s]",
    'name = "Sentinel LLM proxy"',
    `base_url = ${q(`${proxyBaseUrl.replace(/\/+$/, "")}/v1`)}`,
    'wire_api = "responses"',
    `experimental_bearer_token = ${q(token)}`,
    "",
  ].join("\n");
}
