#!/usr/bin/env bash
# Runs inside a Boat VM (as `user`). Idempotent: used for golden snapshot baking and slot boot.
# Reads non-secret configuration from environment variables and secrets from `~/.t3-sentinel/boot-secrets.json`
# (uploaded via `boat scp` with mode 0600 — never passed on the command line!).
#
# Modes:
#   BAKE_CLEAN=1   Install/update t3, verify it starts & capture descriptor/session templates,
#                  optionally install provider runtimes (T3_PREPARE_ACP_AGENTS / T3_INSTALL_PROVIDERS),
#                  then re-probe providers and wait until their on-disk status caches report
#                  `installed: true` (also for T3_VERIFY_ACP_AGENTS / T3_VERIFY_PROVIDERS, verify-only),
#                  then stop t3 and wipe ALL of `~/.t3/userdata` so the golden snapshot is spotless
#                  (provider sign-in tokens included; `providers/` runtimes are kept).
#   (default)      Install provider sign-ins staged by sentinel in `~/.t3-sentinel/provider-sessions/`
#                  (`t3.persistProviderSessions`, mode 0600, same path under `$HOME`) and
#                  write slot's permanent `environment-id` BEFORE t3 starts, start `t3code.service`
#                  and `t3-sentinel-watchdog.service`, optionally register `PROJECT_WORKDIR` via
#                  `t3 project add`, and print one JSON line with `{ environmentId, descriptor, authSession, upstreamToken?, t3Version }`.
#                  With T3_PREPARE_ACP_AGENTS / T3_INSTALL_PROVIDERS set (providers without snapshots), also
#                  install those runtimes once T3 is up; a failure there is logged, not fatal.
#
# Service manager: systemd user units (`t3 service install`) whenever a systemd user manager exists.
# Images without one (e.g. Celesto: no systemctl, custom PID 1) use supervisor mode instead: a small
# bash loop per service (`~/.t3-sentinel/t3-supervisor.sh`, `watchdog-supervisor.sh`) started with
# nohup/setsid, one instance each (flock + pidfile). T3_SENTINEL_SUPERVISOR=1|0 forces the choice.
set -Eeuo pipefail

# An unexpected failure names its line and command on stderr. Without this, a command whose output
# goes to a log file fails the script with an empty error (the Hub sees only `exit 1`). Handled
# failures (`|| true`, `if` tests) never trigger it; command substitutions report through their caller.
on_err() {
  local rc=$? line=$1 cmd=$2
  [ "$BASH_SUBSHELL" = 0 ] || return 0
  printf '[provision] unexpected failure (exit %s) at line %s: %.200s\n' "$rc" "$line" "${cmd%%$'\n'*}" >&2
}
trap 'on_err "$LINENO" "$BASH_COMMAND"' ERR

T3_VERSION="${T3_VERSION:-latest}"
T3_CHANNEL="${T3_CHANNEL:-stable}"
BAKE_CLEAN="${BAKE_CLEAN:-0}"
MINT_UPSTREAM_TOKEN="${MINT_UPSTREAM_TOKEN:-0}"
T3_PREINSTALL_BROWSER="${T3_PREINSTALL_BROWSER:-0}"

t3="$HOME/.local/bin/t3"
sentinel_dir="$HOME/.t3-sentinel"
userdata_dir="$HOME/.t3/userdata"
units="$HOME/.config/systemd/user"
# t3code.service appends stdout to userdata/logs/boot-service.log; systemd fails (209/STDOUT) if the dir is missing
mkdir -p "$sentinel_dir" "$units" "$userdata_dir/logs"
chmod 700 "$sentinel_dir"

# --- klav-forward install/verify during golden-base bakes (never Tailscale-dependent) ---
install_klav_forward_for_bake() {
  [ "$BAKE_CLEAN" = "1" ] || return 0
  [ "${KLAV_PROXY_MODE:-0}" = "1" ] || return 0

  local url="${KLAV_FORWARDER_URL:-}" expected="${KLAV_FORWARDER_SHA256:-}"
  if [ -n "$url" ] || [ -n "$expected" ]; then
    if [ -z "$url" ] || [ -z "$expected" ]; then
      echo "[provision] KLAV_FORWARDER_URL and KLAV_FORWARDER_SHA256 must be set together" >&2
      exit 1
    fi
    if ! command -v curl >/dev/null 2>&1; then
      echo "[provision] curl is required to download klav-forward during bake" >&2
      exit 1
    fi
    if ! command -v sha256sum >/dev/null 2>&1; then
      echo "[provision] sha256sum is required to verify klav-forward during bake" >&2
      exit 1
    fi
    local tmp="$sentinel_dir/klav-forward.download"
    rm -f "$tmp"
    echo "[provision] downloading klav-forward from $url" >&2
    curl -fsSL --retry 3 --connect-timeout 15 --max-time 180 -o "$tmp" "$url"
    local actual
    actual="$(sha256sum "$tmp" | awk '{print $1}')"
    if [ "$actual" != "$(printf '%s' "$expected" | tr 'A-F' 'a-f')" ]; then
      rm -f "$tmp"
      echo "[provision] klav-forward SHA-256 mismatch: expected $expected, got $actual; refusing to install" >&2
      exit 1
    fi
    chmod 755 "$tmp"
    sudo -n install -m 0755 -o root -g root "$tmp" /usr/local/bin/klav-forward
    rm -f "$tmp"
    echo "[provision] klav-forward SHA-256 verified and installed to /usr/local/bin/klav-forward" >&2
  fi

  if ! command -v klav-forward >/dev/null 2>&1; then
    echo "[provision] klav.mode=proxy requires klav-forward in base-t3, but it is not in PATH; configure klav.forwardBinaryPath or klav.forwarderUrl + klav.forwarderSha256" >&2
    exit 1
  fi
  local version_output
  if ! version_output="$(klav-forward --version 2>&1)"; then
    echo "[provision] klav-forward exists but klav-forward --version failed; rebuild base-t3 with a current binary" >&2
    exit 1
  fi
  echo "[provision] klav-forward version: $(printf '%s' "$version_output" | head -n 1)" >&2
}
install_klav_forward_for_bake

# Pick the service manager. Supervisor mode only when there is no systemd at all: systemctl missing,
# or the user manager is unreachable AND PID 1 is not systemd. A transient failure on a systemd host
# (Boat) keeps the systemd path, which then fails loudly as before instead of starting a second T3.
detect_supervisor_mode() {
  case "${T3_SENTINEL_SUPERVISOR:-}" in
    1) echo 1; return ;;
    0) echo 0; return ;;
  esac
  if ! command -v systemctl >/dev/null 2>&1; then echo 1; return; fi
  for _ in 1 2 3 4 5; do
    if systemctl --user show-environment >/dev/null 2>&1; then echo 0; return; fi
    sleep 1
  done
  if [ "$(cat /proc/1/comm 2>/dev/null || true)" = "systemd" ]; then echo 0; else echo 1; fi
}
supervisor_mode="$(detect_supervisor_mode)"
if [ "$supervisor_mode" = "1" ]; then
  echo "[provision] no systemd user manager; running T3 and the watchdog under supervisor loops" >&2
fi

# --- Supervisor mode helpers (unused on systemd hosts) ---
sup_pidfile() { printf '%s/%s-supervisor.pid' "$sentinel_dir" "$1"; }
sup_childfile() { printf '%s/%s-child.pid' "$sentinel_dir" "$1"; }

# Process alive and still running the expected command line (guards against pid reuse)
pid_alive_with() {
  local pid="$1" needle="$2"
  [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null && tr '\0' ' ' <"/proc/$pid/cmdline" 2>/dev/null | grep -qF -- "$needle"
}

sup_running() {
  pid_alive_with "$(cat "$(sup_pidfile "$1")" 2>/dev/null || true)" "$1-supervisor.sh"
}

# write_supervisor <name> <log file> <command...>: a restart loop that sources the klav env (like the
# systemd drop-in) before each start. Restart = kill the child; the loop starts a fresh one.
write_supervisor() {
  local name="$1" log="$2"
  shift 2
  local script="$sentinel_dir/$name-supervisor.sh"
  {
    echo '#!/usr/bin/env bash'
    echo "# Generated by provision-base.sh (supervisor mode). Restarts '$name' whenever it exits."
    echo 'set -u'
    printf 'pidfile=%q\n' "$(sup_pidfile "$name")"
    printf 'childfile=%q\n' "$(sup_childfile "$name")"
    printf 'log=%q\n' "$log"
    printf 'lock=%q\n' "$sentinel_dir/$name-supervisor.lock"
    printf 'cmd=(%s)\n' "$(printf '%q ' "$@")"
    cat <<'SUP'
exec 9>"$lock"
flock -n 9 || exit 0
echo $$ >"$pidfile"
child=""
trap '[ -n "$child" ] && kill "$child" 2>/dev/null; exit 0' TERM INT
while true; do
  mkdir -p "$(dirname "$log")"
  (
    if [ -d "$HOME/.npm-global/bin" ]; then PATH="$HOME/.npm-global/bin:$PATH"; export PATH; fi
    if [ -f "$HOME/.klav-forward/env.systemd" ]; then set -a; . "$HOME/.klav-forward/env.systemd"; set +a; fi
    if [ -f "$HOME/.t3-sentinel/preview.env" ]; then set -a; . "$HOME/.t3-sentinel/preview.env"; set +a; fi
    exec 9>&- "${cmd[@]}"
  ) >>"$log" 2>&1 </dev/null &
  child=$!
  echo "$child" >"$childfile"
  wait "$child"
  sleep 2
done
SUP
  } >"$script.tmp"
  chmod 700 "$script.tmp"
  mv -f "$script.tmp" "$script"
}

sup_start() {
  local name="$1"
  sup_running "$name" && return 0
  nohup setsid bash "$sentinel_dir/$name-supervisor.sh" </dev/null >/dev/null 2>&1 &
  for _ in $(seq 1 50); do
    sup_running "$name" && return 0
    sleep 0.1
  done
  echo "[provision] $name supervisor did not start" >&2
  return 1
}

# Kill the current child and wait until it is gone; the supervisor loop starts a new one
sup_kill_child() {
  local name="$1" child
  child="$(cat "$(sup_childfile "$name")" 2>/dev/null || true)"
  [ -n "$child" ] && kill -0 "$child" 2>/dev/null || return 0
  kill "$child" 2>/dev/null || true
  for _ in $(seq 1 100); do
    kill -0 "$child" 2>/dev/null || return 0
    sleep 0.1
  done
  kill -9 "$child" 2>/dev/null || true
}

sup_restart() {
  local name="$1"
  if sup_running "$name"; then sup_kill_child "$name"; else sup_kill_child "$name"; sup_start "$name"; fi
}

sup_stop() {
  local name="$1" pid
  pid="$(cat "$(sup_pidfile "$name")" 2>/dev/null || true)"
  if pid_alive_with "$pid" "$name-supervisor.sh"; then kill "$pid" 2>/dev/null || true; fi
  sup_kill_child "$name"
  rm -f "$(sup_pidfile "$name")" "$(sup_childfile "$name")"
}

sup_child_alive() {
  local child
  child="$(cat "$(sup_childfile "$1")" 2>/dev/null || true)"
  [ -n "$child" ] && kill -0 "$child" 2>/dev/null
}

# --- Provider CLIs in a user-owned npm prefix ---
# Some images (Daytona's) keep global npm packages in a root-owned /usr/local, so T3's own provider
# update (`npm i -g`) fails with EACCES. Global installs move to ~/.npm-global, ahead on PATH, and
# the provider CLIs are refreshed there in the background on every boot and wake so a VM reports
# current versions without slowing the boot. T3_UPDATE_PROVIDER_CLIS=0 skips the refresh.
npm_user_prefix="$HOME/.npm-global"
if command -v npm >/dev/null 2>&1 && [ ! -w "$(npm prefix -g 2>/dev/null || echo /)/lib" ]; then
  mkdir -p "$npm_user_prefix/bin" "$npm_user_prefix/lib"
  npm config set prefix "$npm_user_prefix" >/dev/null 2>&1 || true
  for rc in "$HOME/.profile" "$HOME/.bashrc"; do
    # shellcheck disable=SC2016 # expanded by the login shell
    grep -qs '.npm-global/bin' "$rc" || echo 'export PATH="$HOME/.npm-global/bin:$PATH"' >>"$rc"
  done
fi
if [ -d "$npm_user_prefix/bin" ]; then
  case ":$PATH:" in *":$npm_user_prefix/bin:"*) ;; *) export PATH="$npm_user_prefix/bin:$PATH" ;; esac
  if [ "$BAKE_CLEAN" != "1" ] && [ "${T3_UPDATE_PROVIDER_CLIS:-1}" = "1" ]; then
    provider_pkgs=()
    command -v claude >/dev/null 2>&1 && provider_pkgs+=("@anthropic-ai/claude-code@latest")
    command -v codex >/dev/null 2>&1 && provider_pkgs+=("@openai/codex@latest")
    if [ "${#provider_pkgs[@]}" -gt 0 ]; then
      nohup setsid npm i -g --no-fund --no-audit "${provider_pkgs[@]}" \
        >"$sentinel_dir/provider-cli-update.log" 2>&1 </dev/null &
    fi
  fi
fi

# --- T3 service (systemd unit or supervisor loop) ---
t3_service_install() {
  if [ "$supervisor_mode" = "1" ]; then
    write_supervisor t3 "$userdata_dir/logs/boot-service.log" "$t3" serve
  else
    "$t3" service install --allow-downgrade >/dev/null
  fi
}
t3_service_reload() {
  [ "$supervisor_mode" = "1" ] || systemctl --user daemon-reload
}
t3_service_is_active() {
  if [ "$supervisor_mode" = "1" ]; then
    sup_running t3 && sup_child_alive t3
  else
    systemctl --user is-active --quiet t3code.service
  fi
}
t3_service_restart() {
  if [ "$supervisor_mode" = "1" ]; then
    sup_restart t3
  else
    # Clear start-limit-hit (StartLimitBurst=5) left by boot attempts that ran before logs/ existed
    systemctl --user reset-failed t3code.service 2>/dev/null || true
    systemctl --user restart t3code.service
  fi
}
t3_services_stop() {
  if [ "$supervisor_mode" = "1" ]; then
    sup_stop t3
    sup_stop watchdog
    pkill -f "chrome-headless-shell" 2>/dev/null || true
  else
    systemctl --user stop t3code.service 2>/dev/null || true
    systemctl --user stop t3-sentinel-watchdog.service 2>/dev/null || true
    # Agent/probe helpers (e.g. Devin's background ACP checks) run in app-t3code.slice, outside t3code.service's cgroup
    systemctl --user stop app-t3code.slice 2>/dev/null || true
  fi
}

# --- Optional tailcat transport (vmTransport: tailcat) ---
# The VM reaches Sentinel (watchdog, LLM/MCP proxies) through `tailcat forward` to the Sentinel host's
# tailcat address instead of public HTTPS. Sentinel's hostnames resolve to 127.0.0.1 so requests keep
# their Host header. Supervised in every mode; the loop re-adds the hosts entries before each start
# because container runtimes may rewrite /etc/hosts on restart.
if [ -n "${T3_TAILCAT_HUB:-}" ]; then
  tc_bin="$(command -v tailcat || true)"
  if [ -z "$tc_bin" ]; then
    tc_ver="${T3_TAILCAT_VERSION:-0.8.0}"
    case "$(uname -m)" in x86_64) tc_arch=amd64 ;; aarch64 | arm64) tc_arch=arm64 ;; *) tc_arch="$(uname -m)" ;; esac
    mkdir -p "$HOME/.local/bin"
    curl -fsSL "https://github.com/tailscale/tailcat/releases/download/v${tc_ver}/tailcat_${tc_ver}_linux_${tc_arch}.tar.gz" |
      tar -xz -C "$HOME/.local/bin" tailcat
    tc_bin="$HOME/.local/bin/tailcat"
  fi
  # The forward keeps listening after the Hub's `tailcat serve` restarts, but its tunnel is dead and
  # every request hangs. A probe through the tunnel every 20s ends the loop after 3 straight
  # failures (no HTTP response at all) so the supervisor starts a fresh forward.
  # shellcheck disable=SC2016 # expanded by the supervisor's bash -c
  tc_loop='for h in $T3_TAILCAT_HOSTS; do grep -qE "^127\.0\.0\.1[[:space:]](.*[[:space:]])?$h([[:space:]]|\$)" /etc/hosts || echo "127.0.0.1 $h" | sudo -n tee -a /etc/hosts >/dev/null; done
"$0" forward --key=new "$T3_TAILCAT_HUB" "$T3_TAILCAT_PORT:$T3_TAILCAT_HUB_PORT" & fwd=$!
trap "kill $fwd 2>/dev/null" EXIT TERM INT
probe_host="${T3_TAILCAT_HOSTS%% *}"; fails=0; sleep 15
while kill -0 "$fwd" 2>/dev/null; do
  code="$(curl -s -m 8 -o /dev/null -w "%{http_code}" -H "Host: ${probe_host:-localhost}" "http://127.0.0.1:$T3_TAILCAT_PORT/health" || true)"
  if [ "${code:-000}" = "000" ]; then fails=$((fails + 1)); else fails=0; fi
  if [ "$fails" -ge 3 ]; then echo "[tailcat] Hub unreachable through the tunnel 3 times; reconnecting" >&2; break; fi
  sleep 20
done'
  write_supervisor tailcat "$sentinel_dir/tailcat.log" env \
    T3_TAILCAT_HOSTS="${T3_TAILCAT_HOSTS:-}" T3_TAILCAT_HUB="$T3_TAILCAT_HUB" \
    T3_TAILCAT_PORT="${T3_TAILCAT_PORT:-18787}" T3_TAILCAT_HUB_PORT="${T3_TAILCAT_HUB_PORT:-8080}" \
    bash -c "$tc_loop" "$tc_bin"
  sup_restart tailcat
fi

restart_t3=0
t3_binary_changed=0
installed_ver="$("$t3" --version 2>/dev/null || true)"

# With T3_NO_DOWNGRADE=1 (a woken VM moved to the version fresh chats get), true when the installed
# T3 is already newer than T3_VERSION, so it is kept instead of reinstalled older
t3_keep_newer() {
  [ "${T3_NO_DOWNGRADE:-0}" = "1" ] || return 1
  local have="${installed_ver#t3 v}"
  [ -n "$have" ] && [ "$have" != "$installed_ver" ] || return 1
  [ "$(printf '%s\n%s\n' "$have" "$T3_VERSION" | sort -V | tail -n 1)" = "$have" ] && [ "$have" != "$T3_VERSION" ]
}

# Runs the T3 installer with the given env assignments; on failure shows the end of its log
install_t3() {
  if ! curl -fsSL https://t3.codes/install.sh | env "$@" sh >"$sentinel_dir/install.log" 2>&1; then
    echo "[provision] T3 install failed; end of $sentinel_dir/install.log:" >&2
    tail -n 20 "$sentinel_dir/install.log" >&2 || true
    exit 1
  fi
}

# Sentinel passes an exact T3_VERSION on providers without snapshots, so the installer downloads
# that release directly instead of listing releases through the rate-limited GitHub API.
# On snapshot providers with `t3.version: latest` and `autoUpdateOnWake: false`, Sentinel sets
# `T3_SKIP_LATEST_UPDATE=1` on VM boots so every chat does not hit the GitHub API to re-check `t3 update`.
if [ ! -x "$t3" ]; then
  if [ "$T3_VERSION" = "latest" ]; then
    install_t3 T3CODE_CHANNEL="$T3_CHANNEL"
  else
    install_t3 T3CODE_VERSION="$T3_VERSION"
  fi
  restart_t3=1
  t3_binary_changed=1
elif [ "$T3_VERSION" = "latest" ]; then
  if [ "$BAKE_CLEAN" = "1" ] || [ "${T3_SKIP_LATEST_UPDATE:-0}" != "1" ]; then
    if ! "$t3" update --channel "$T3_CHANNEL" --yes >"$sentinel_dir/update.log" 2>&1; then
      # A wake or boot keeps a working T3 rather than failing on a transient release-listing error;
      # a bake fails, so it never freezes an outdated T3 into the golden snapshot
      if [ "$BAKE_CLEAN" != "1" ] && "$t3" --version >/dev/null 2>&1; then
        echo "[provision] warning: t3 update failed; keeping ${installed_ver:-the installed t3}. End of $sentinel_dir/update.log:" >&2
        tail -n 20 "$sentinel_dir/update.log" >&2 || true
      else
        echo "[provision] t3 update failed; end of $sentinel_dir/update.log:" >&2
        tail -n 20 "$sentinel_dir/update.log" >&2 || true
        exit 1
      fi
    fi
    new_ver="$("$t3" --version 2>/dev/null || true)"
    if [ "$installed_ver" != "$new_ver" ]; then
      restart_t3=1
      t3_binary_changed=1
    fi
  fi
elif [ "$installed_ver" != "t3 v$T3_VERSION" ] && ! t3_keep_newer; then
  install_t3 T3CODE_VERSION="$T3_VERSION"
  restart_t3=1
  t3_binary_changed=1
fi

wait_for_t3() {
  for _ in $(seq 1 120); do
    if curl -sf --max-time 3 -o /dev/null http://127.0.0.1:3773/.well-known/t3/environment; then
      return 0
    fi
    sleep 0.5
  done
  echo "T3 server did not start on :3773" >&2
  tail -n 40 "$userdata_dir/logs/boot-service.log" >&2 || true
  return 1
}

# Installs provider runtimes (T3_PREPARE_ACP_AGENTS / T3_INSTALL_PROVIDERS) through the local T3 server,
# then waits until their status caches report installed. Usage: run_provider_setup <t3 bearer token>
run_provider_setup() {
    js_runner="node"
    if command -v bun >/dev/null 2>&1; then js_runner="bun"; elif [ -x "$HOME/.bun/bin/bun" ]; then js_runner="$HOME/.bun/bin/bun"; fi
    SMOKE_TOK="$1" ACP_LIST="${T3_PREPARE_ACP_AGENTS:-}" PROV_LIST="${T3_INSTALL_PROVIDERS:-}" \
      VERIFY_ACP_LIST="${T3_VERIFY_ACP_AGENTS:-}" VERIFY_PROV_LIST="${T3_VERIFY_PROVIDERS:-}" \
      VERIFY_TIMEOUT_SECS="${T3_PROVIDER_VERIFY_TIMEOUT_SECS:-180}" \
      CACHE_DIR="$HOME/.t3/caches" SETTINGS_PATH="$userdata_dir/settings.json" "$js_runner" -e '
      (async () => {
      const fs = require("fs");
      const pathMod = require("path");
      const tok = process.env.SMOKE_TOK;
      const csv = (v) => (v || "").split(",").map(s => s.trim()).filter(Boolean);
      const acpAgents = csv(process.env.ACP_LIST);
      const installProvs = csv(process.env.PROV_LIST);
      const verifyAgents = [...new Set([...acpAgents, ...csv(process.env.VERIFY_ACP_LIST)])];
      const verifyProvs = [...new Set([...installProvs, ...csv(process.env.VERIFY_PROV_LIST)])];
      if (typeof WebSocket === "undefined") {
        console.error("[bake] WebSocket global unavailable in JS runtime; cannot install or verify providers");
        process.exit(1);
      }
      const tickRes = await fetch("http://127.0.0.1:3773/api/auth/websocket-ticket/rpc", {
        method: "POST",
        headers: { authorization: "Bearer " + tok },
      });
      if (!tickRes.ok) throw new Error("ws ticket failed: HTTP " + tickRes.status);
      const { ticket } = await tickRes.json();
      const ws = new WebSocket("ws://127.0.0.1:3773/ws?wsTicket=" + encodeURIComponent(ticket) + "&orchestrationProtocol=2");
      await new Promise((res, rej) => {
        ws.addEventListener("open", res);
        ws.addEventListener("error", () => rej(new Error("local t3 ws failed")));
      });
      let seq = 1;
      const waiters = new Map();
      const streamHandlers = new Map();
      ws.addEventListener("message", (ev) => {
        const raw = JSON.parse(String(ev.data));
        const frames = Array.isArray(raw) ? raw : [raw];
        for (const f of frames) {
          if (f._tag === "Ping") { ws.send(JSON.stringify({ _tag: "Pong" })); continue; }
          const id = String(f.requestId ?? "");
          if (f._tag === "Chunk" && streamHandlers.has(id)) {
            ws.send(JSON.stringify({ _tag: "Ack", requestId: f.requestId }));
            streamHandlers.get(id)(f.values || []);
          } else if (f._tag === "Exit" && waiters.has(id)) {
            const w = waiters.get(id);
            waiters.delete(id);
            w(f.exit);
          }
        }
      });
      function callUnary(tag, payload, timeoutMs = 600000) {
        const id = seq++;
        return new Promise((resolve, reject) => {
          const t = setTimeout(() => { waiters.delete(String(id)); reject(new Error(tag + " timed out")); }, timeoutMs);
          waiters.set(String(id), (exit) => {
            clearTimeout(t);
            if (exit && exit._tag === "Success") resolve(exit.value);
            else reject(new Error(tag + " failed: " + JSON.stringify(exit)));
          });
          ws.send(JSON.stringify({ _tag: "Request", id, tag, payload, headers: [] }));
        });
      }
      for (const agentId of acpAgents) {
        console.error("[bake] preparing ACP Registry agent: " + agentId + "...");
        const res = await callUnary("server.prepareAcpRegistryAgent", { agentId }, 300000);
        console.error("[bake] prepared ACP agent " + agentId + ": " + JSON.stringify(res));
      }
      for (const instanceId of installProvs) {
        console.error("[bake] installing managed provider runtime: " + instanceId + "...");
        const subId = seq++;
        let doneResolve, doneReject;
        const donePromise = new Promise((res, rej) => { doneResolve = res; doneReject = rej; });
        const t = setTimeout(() => doneReject(new Error("provider install timed out: " + instanceId)), 600000);
        streamHandlers.set(String(subId), (vals) => {
          for (const st of vals) {
            if (!st || typeof st !== "object") continue;
            console.error("[bake] provider " + instanceId + " phase=" + st.phase + (st.message ? " (" + st.message + ")" : ""));
            if (st.phase === "succeeded") { clearTimeout(t); doneResolve(st); }
            else if (st.phase === "failed" || st.phase === "cancelled") { clearTimeout(t); doneReject(new Error(st.error || st.message || st.phase)); }
          }
        });
        ws.send(JSON.stringify({ _tag: "Request", id: subId, tag: "provider.install.subscribe", payload: { instanceId }, headers: [] }));
        const startState = await callUnary("provider.install.start", { instanceId }, 120000);
        console.error("[bake] provider.install.start(" + instanceId + ") -> phase=" + startState?.phase);
        if (startState?.phase === "succeeded") { clearTimeout(t); doneResolve(startState); }
        else if (startState?.phase === "failed") { clearTimeout(t); doneReject(new Error(startState.error || "failed")); }
        await donePromise;
        ws.send(JSON.stringify({ _tag: "Interrupt", requestId: subId }));
        streamHandlers.delete(String(subId));
        console.error("[bake] provider runtime ready: " + instanceId);
      }

      // Instances whose status cache must say installed. ACP Registry agents map to the
      // providerInstances entry (driver acpRegistry, config.agentId) that references them.
      const expected = new Set(verifyProvs);
      let settings = {};
      try { settings = JSON.parse(fs.readFileSync(process.env.SETTINGS_PATH, "utf8")); } catch {}
      const instances = (settings && settings.providerInstances) || {};
      let configProviders = null;
      for (const agentId of verifyAgents) {
        const ids = Object.entries(instances)
          .filter(([, inst]) => inst && inst.driver === "acpRegistry" && inst.config && inst.config.source !== "local"
            && typeof inst.config.agentId === "string" && inst.config.agentId.trim() === agentId)
          .map(([id]) => id);
        if (ids.length === 0) {
          if (configProviders === null) {
            configProviders = await callUnary("server.getConfig", {}, 30000).then((c) => c.providers || []).catch(() => []);
          }
          const fallback = "acpRegistry_" + agentId;
          const known = configProviders.some((p) => p.instanceId === fallback && p.driver === "acpRegistry")
            || fs.existsSync(pathMod.join(process.env.CACHE_DIR, fallback + ".json"));
          if (known) ids.push(fallback);
        }
        if (ids.length === 0) {
          console.error("[bake] WARNING: no provider instance references ACP agent " + agentId + "; nothing to verify for it");
        }
        for (const id of ids) expected.add(id);
      }
      if (expected.size === 0) { ws.close(); process.exit(0); }

      const ids = [...expected];
      const deadline = Date.now() + Number(process.env.VERIFY_TIMEOUT_SECS) * 1000;
      const readCache = (id) => {
        try { return JSON.parse(fs.readFileSync(pathMod.join(process.env.CACHE_DIR, id + ".json"), "utf8")); }
        catch { return null; }
      };
      const pending = () => ids.filter((id) => { const c = readCache(id); return !(c && c.installed === true); });
      const remainingMs = () => Math.max(1000, deadline - Date.now());
      const note = (what) => (err) => console.error("[bake] " + what + " did not complete: " + (err && err.message ? err.message : err));

      // A full pass re-probes every live instance and rewrites the caches. It joins a pass already in
      // flight (possibly the boot probe from before the installs), so also refresh each instance directly.
      console.error("[bake] re-probing providers; waiting for caches of " + ids.join(", ") + " to report installed...");
      // Judge only after these first refreshes settle (or the deadline hits): files that already say
      // installed may be rewritten by a probe still running, and t3 must not be stopped mid-probe.
      const firstRefreshes = [callUnary("server.refreshProviders", {}, remainingMs()).catch(note("server.refreshProviders"))];
      const inFlight = new Set();
      const refreshOne = (id) => {
        if (inFlight.has(id)) return null;
        inFlight.add(id);
        return callUnary("server.refreshProviders", { instanceId: id }, remainingMs())
          .catch(note("server.refreshProviders(" + id + ")"))
          .finally(() => inFlight.delete(id));
      };
      for (const id of ids) firstRefreshes.push(refreshOne(id));
      let refreshed = false;
      Promise.allSettled(firstRefreshes).then(() => { refreshed = true; });

      let lastNudge = Date.now();
      while ((!refreshed || pending().length > 0) && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 2000));
        if (Date.now() - lastNudge >= 30000) {
          lastNudge = Date.now();
          pending().forEach(refreshOne);
        }
      }
      const stale = pending();
      for (const id of ids) {
        const c = readCache(id);
        console.error("[bake] provider cache " + id + ": " + (c
          ? "installed=" + c.installed + " enabled=" + c.enabled + " status=" + c.status + " checkedAt=" + c.checkedAt + (c.message ? " message=" + JSON.stringify(c.message) : "")
          : "missing"));
      }
      if (stale.length > 0) {
        console.error("[bake] provider status caches still not installed after " + process.env.VERIFY_TIMEOUT_SECS + "s: " + stale.join(", ") + "; refusing to snapshot");
        process.exit(1);
      }
      console.error("[bake] provider status caches verified: " + ids.join(", "));
      ws.close();
      process.exit(0);
      })().catch((err) => { console.error("[bake] provider pre-install error:", err); process.exit(1); });
    '
}

# Pre-install T3's pinned headless browser into ~/.t3/tools by using T3 itself: open a temporary
# server-runtime preview tab, attach to its stream until the browser install completes, then close it.
preinstall_browser() {
  local smoke_token="$1" setup_log js_runner
  echo "[bake] pre-installing T3 headless browser..." >&2
  setup_log="$sentinel_dir/browser-setup.log"
  if command -v sudo >/dev/null 2>&1 && sudo -n true 2>/dev/null; then
    if ! sudo -n -H "$t3" browser setup >"$setup_log" 2>&1; then
      echo "[bake] WARNING: t3 browser setup with sudo failed; continuing (details in $setup_log)" >&2
    fi
  else
    echo "[bake] WARNING: passwordless sudo is unavailable; browser host setup may be incomplete" >&2
    if ! "$t3" browser setup >"$setup_log" 2>&1; then
      echo "[bake] WARNING: unprivileged t3 browser setup failed; continuing (details in $setup_log)" >&2
    fi
  fi

  js_runner="node"
  if command -v bun >/dev/null 2>&1; then js_runner="bun"; elif [ -x "$HOME/.bun/bin/bun" ]; then js_runner="$HOME/.bun/bin/bun"; fi
  SMOKE_TOK="$smoke_token" BROWSER_ROOT="$HOME/.t3/tools/chrome-headless-shell" timeout 330 "$js_runner" -e '
    (async () => {
      const fs = require("fs");
      const pathMod = require("path");
      const base = "http://127.0.0.1:3773";
      const tok = process.env.SMOKE_TOK;
      const browserRoot = process.env.BROWSER_ROOT;
      const threadId = "bake-browser-preinstall";
      const deadline = Date.now() + 300000;
      const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));
      const log = (msg) => console.error("[bake] " + msg);
      if (typeof WebSocket === "undefined") throw new Error("WebSocket global unavailable in JS runtime");

      const issueTicket = async (use) => {
        const res = await fetch(base + "/api/auth/websocket-ticket/" + use, {
          method: "POST",
          headers: { authorization: "Bearer " + tok },
        });
        if (!res.ok) throw new Error(use + " websocket ticket failed: HTTP " + res.status);
        return (await res.json()).ticket;
      };

      const control = new WebSocket("ws://127.0.0.1:3773/ws?wsTicket=" + encodeURIComponent(await issueTicket("rpc")) + "&orchestrationProtocol=2");
      await new Promise((resolve, reject) => {
        control.addEventListener("open", resolve);
        control.addEventListener("error", () => reject(new Error("local t3 control websocket failed")));
      });
      let seq = 1;
      const waiters = new Map();
      control.addEventListener("message", (ev) => {
        const raw = JSON.parse(String(ev.data));
        for (const frame of Array.isArray(raw) ? raw : [raw]) {
          if (frame._tag === "Ping") { control.send(JSON.stringify({ _tag: "Pong" })); continue; }
          if (frame._tag !== "Exit") continue;
          const waiter = waiters.get(String(frame.requestId));
          if (!waiter) continue;
          waiters.delete(String(frame.requestId));
          waiter(frame.exit);
        }
      });
      const callUnary = (tag, payload, timeoutMs = 30000) => {
        const id = seq++;
        return new Promise((resolve, reject) => {
          const timer = setTimeout(() => {
            waiters.delete(String(id));
            reject(new Error(tag + " timed out"));
          }, timeoutMs);
          waiters.set(String(id), (exit) => {
            clearTimeout(timer);
            if (exit && exit._tag === "Success") resolve(exit.value);
            else reject(new Error(tag + " failed: " + JSON.stringify(exit)));
          });
          control.send(JSON.stringify({ _tag: "Request", id, tag, payload, headers: [] }));
        });
      };

      const executableName = process.platform === "win32" ? "chrome-headless-shell.exe" : "chrome-headless-shell";
      const installedExecutable = () => {
        try {
          for (const platform of fs.readdirSync(browserRoot)) {
            if (platform.startsWith(".")) continue;
            const platformDir = pathMod.join(browserRoot, platform);
            if (!fs.statSync(platformDir).isDirectory()) continue;
            for (const version of fs.readdirSync(platformDir)) {
              if (version.startsWith(".")) continue;
              const executable = pathMod.join(platformDir, version, executableName);
              if (fs.existsSync(executable)) return executable;
            }
          }
        } catch {}
        return null;
      };

      let tabId = null;
      let media = null;
      try {
        const opened = await callUnary("preview.open", {
          threadId,
          url: base + "/.well-known/t3/environment",
          runtime: "server",
          reveal: false,
        }, 60000);
        tabId = opened && opened.tabId;
        if (!tabId) throw new Error("preview.open returned no tabId");

        let mediaState = "closed";
        let attached = false;
        let lastClose = "";
        const mediaSockets = new Set();
        const connectMedia = async () => {
          const ticket = await issueTicket("media");
          const params = new URLSearchParams({
            threadId,
            tabId,
            maxWidth: "320",
            maxHeight: "200",
            interactive: "false",
            wsTicket: ticket,
          });
          const socket = new WebSocket("ws://127.0.0.1:3773/api/preview-stream/ws?" + params.toString());
          mediaSockets.add(socket);
          media = socket;
          mediaState = "connecting";
          socket.addEventListener("open", () => {
            if (media !== socket) return;
            mediaState = "open";
            attached = true;
          });
          socket.addEventListener("close", (ev) => {
            mediaSockets.delete(socket);
            if (media !== socket) return;
            mediaState = "closed";
            lastClose = "close " + ev.code + (ev.reason ? " " + ev.reason : "");
          });
          socket.addEventListener("error", () => {
            if (media !== socket) return;
            if (mediaState === "connecting") mediaState = "closed";
          });
        };

        await connectMedia();
        let lastReconnectAt = Date.now();
        // Wait until chrome-headless-shell is actually installed on disk (a media WS can open
        // briefly before closing with 4503 or while download is still staging).
        while (!installedExecutable() && Date.now() < deadline) {
          if (mediaState === "closed" && Date.now() - lastReconnectAt >= 1500) {
            lastReconnectAt = Date.now();
            try {
              await connectMedia();
            } catch (err) {
              log("preview stream reconnect failed: " + (err && err.message ? err.message : err));
            }
          }
          await sleep(500);
        }

        const installed = installedExecutable();
        for (const socket of mediaSockets) {
          try { socket.close(); } catch {}
        }
        if (installed) log("headless browser installed at " + installed);
        else throw new Error("chrome-headless-shell executable did not appear on disk before timeout" + (lastClose ? " (" + lastClose + ")" : ""));
      } finally {
        if (tabId) {
          try {
            await callUnary("preview.close", { threadId, tabId }, 10000);
          } catch (err) {
            log("WARNING: temporary preview tab close failed: " + (err && err.message ? err.message : err));
          }
        }
        try { control.close(); } catch {}
      }
    })().catch((err) => { console.error("[bake] browser pre-install error:", err); process.exit(1); });
  '
}

if [ "$BAKE_CLEAN" = "1" ]; then
  wipe_userdata() {
    rm -rf \
      "$userdata_dir/statev2.sqlite" "$userdata_dir/statev2.sqlite-wal" "$userdata_dir/statev2.sqlite-shm" \
      "$userdata_dir/server-owner.sqlite" "$userdata_dir/server-owner.sqlite-journal" \
      "$userdata_dir/environment-id" "$userdata_dir/settings.json" "$userdata_dir/keybindings.json" \
      "$userdata_dir/logs" "$userdata_dir/worktrees" "$userdata_dir/attachments" "$userdata_dir/auth" \
      "$userdata_dir/browser-profiles" "$userdata_dir/preview-downloads" \
      "$sentinel_dir/watchdog.json" "$sentinel_dir/boot-secrets.json" "$sentinel_dir/t3-settings.json" "$sentinel_dir/mcp-servers.json" "$sentinel_dir/saw-thread" "$sentinel_dir/browser-setup.log" "$sentinel_dir/preview.env" \
      "$HOME/.klav-forward" "$units/t3code.service.d/klav-env.conf" "$units/t3code.service.d/preview-env.conf" \
      "$sentinel_dir/provider-sessions" \
      "$userdata_dir"/providers/antigravity/*/antigravity-acp/antigravity-oauth-token \
      "$userdata_dir"/providers/antigravity/*/antigravity-acp/acp_token.json \
      "$HOME/.local/share/devin/credentials.toml" \
      "$HOME"/.t3/caches/acp-auth-*.json
  }
  wipe_and_verify_clean() {
    t3_services_stop
    # The sandbox home is FUSE (ascii-lazyfs), which can briefly return EBUSY on files t3 just closed; retry
    for attempt in $(seq 1 30); do
      if wipe_userdata 2>/dev/null; then
        [ "$attempt" = 1 ] || echo "[bake] userdata wipe succeeded on attempt $attempt" >&2
        break
      fi
      if [ "$attempt" = 30 ]; then
        sudo -n bash -c 'for p in /proc/[0-9]*; do ls -l "$p/fd" 2>/dev/null | grep -q "/.t3/userdata/statev2" && echo "[bake] holding statev2: $p $(tr "\0" " " < "$p/cmdline")"; done' >&2 || true
        wipe_userdata
      fi
      sleep 2
    done
    # Keep logs/ so t3code.service can open its stdout log when VMs boot from this snapshot
    mkdir -p "$userdata_dir/logs"
    # Provider sign-ins must never be frozen into a snapshot
    # (Scoped per directory: e.g. Antigravity's own cache/acp-auth-state.json is not T3's ACP sign-in marker)
    leaked="$({
      find "$userdata_dir/providers/antigravity" "$sentinel_dir" \( -name antigravity-oauth-token -o -name acp_token.json -o -name credentials.toml \) -print
      find "$HOME/.local/share/devin" -maxdepth 1 -name credentials.toml -print
      find "$HOME/.t3/caches" -maxdepth 1 -name 'acp-auth-*.json' -print
    } 2>/dev/null || true)"
    if [ -n "$leaked" ]; then
      echo "[bake] provider credential files survived the wipe; refusing to snapshot:" >&2
      echo "$leaked" >&2
      exit 1
    fi
  }

  # Fast project bake: when built from a base snapshot that already carries the exact target T3 version
  # and verified provider caches (and the Hub already cached the project template), skip starting
  # `t3 serve` and re-probing providers. Falls through to full verification if the installed T3 differs.
  if [ "${BAKE_FAST:-0}" = "1" ] && [ "$restart_t3" = "0" ] && [ "$T3_VERSION" != "latest" ] && [ "$installed_ver" = "t3 v$T3_VERSION" ]; then
    default_branch=""
    if [ -n "${BAKE_PROJECT_WORKDIR:-}" ] && git -C "$BAKE_PROJECT_WORKDIR" rev-parse --git-dir >/dev/null 2>&1; then
      default_branch="$(git -C "$BAKE_PROJECT_WORKDIR" symbolic-ref --quiet --short refs/remotes/origin/HEAD 2>/dev/null | sed 's#^origin/##' || true)"
      [ -n "$default_branch" ] || default_branch="$(git -C "$BAKE_PROJECT_WORKDIR" rev-parse --abbrev-ref HEAD 2>/dev/null || true)"
      [ "$default_branch" != "HEAD" ] || default_branch=""
    fi
    wipe_and_verify_clean
    VER="$installed_ver" BRANCH="$default_branch" node -e '
      console.log(JSON.stringify({
        t3Version: process.env.VER,
        ...(process.env.BRANCH ? { defaultBranch: process.env.BRANCH } : {}),
        cleaned: true,
        fast: true,
      }));
    '
    exit 0
  fi

  # If a t3-settings.json template was uploaded for base bake, install it temporarily so provider setup sees enabled providers
  if [ -f "$sentinel_dir/t3-settings.json" ]; then
    cp "$sentinel_dir/t3-settings.json" "$userdata_dir/settings.json"
    chmod 600 "$userdata_dir/settings.json"
  fi

  # Smoke-test t3 serve & capture real descriptor + auth session templates before wiping per-VM userdata
  t3_service_install
  t3_service_reload
  t3_service_restart
  wait_for_t3

  smoke_token="$(timeout 30 "$t3" auth session issue --token-only --ttl 1h --label bake-smoke)"
  descriptor="$(curl -sf --max-time 5 http://127.0.0.1:3773/.well-known/t3/environment)"
  auth_session="$(curl -sf --max-time 5 -H "Authorization: Bearer $smoke_token" http://127.0.0.1:3773/api/auth/session || echo '{}')"
  ver="$("$t3" --version 2>/dev/null || echo unknown)"

  # Optionally pre-prepare ACP Registry agents (e.g. devin) and managed provider runtimes (e.g. antigravity),
  # then make sure their provider status caches (`~/.t3/caches/<instanceId>.json`) say installed before the
  # snapshot is taken. T3 probes providers at boot, before the installs above, and writes `installed:false`;
  # new VMs hydrate from those files, so a stale cache in the snapshot shows "Not found" until a re-check.
  if [ -n "${T3_PREPARE_ACP_AGENTS:-}" ] || [ -n "${T3_INSTALL_PROVIDERS:-}" ] \
    || [ -n "${T3_VERIFY_ACP_AGENTS:-}" ] || [ -n "${T3_VERIFY_PROVIDERS:-}" ]; then
    run_provider_setup "$smoke_token"
  fi

  # Optional browser pre-bake. The stream attach triggers T3's pinned, checksum-verified
  # chrome-headless-shell install; the wipe below removes userdata but intentionally keeps ~/.t3/tools.
  if [ "$T3_PREINSTALL_BROWSER" = "1" ]; then
    preinstall_browser "$smoke_token"
  fi

  # Project bakes: the project as the VM's own T3 reports it (its shell row, with `repositoryIdentity`),
  # its refs (`vcs.listRefs`) and its default branch, so the Hub can show the project, offer
  # "Run on" and fill the ref picker before any chat VM of the project has run. The wipe below
  # removes the project registered here.
  project_capture=""
  default_branch=""
  if [ -n "${BAKE_PROJECT_WORKDIR:-}" ] && git -C "$BAKE_PROJECT_WORKDIR" rev-parse --git-dir >/dev/null 2>&1; then
    default_branch="$(git -C "$BAKE_PROJECT_WORKDIR" symbolic-ref --quiet --short refs/remotes/origin/HEAD 2>/dev/null | sed 's#^origin/##' || true)"
    [ -n "$default_branch" ] || default_branch="$(git -C "$BAKE_PROJECT_WORKDIR" rev-parse --abbrev-ref HEAD 2>/dev/null || true)"
    [ "$default_branch" != "HEAD" ] || default_branch=""
    js_runner="node"
    if command -v bun >/dev/null 2>&1; then js_runner="bun"; elif [ -x "$HOME/.bun/bin/bun" ]; then js_runner="$HOME/.bun/bin/bun"; fi
    project_capture="$(SMOKE_TOK="$smoke_token" WORKDIR="$BAKE_PROJECT_WORKDIR" timeout 90 "$js_runner" -e '
      (async () => {
        const base = "http://127.0.0.1:3773";
        const auth = { authorization: "Bearer " + process.env.SMOKE_TOK, "x-t3-orchestration-protocol": "2" };
        const workdir = process.env.WORKDIR;
        const shellProject = async () => {
          const res = await fetch(base + "/api/orchestration/shell", { headers: auth });
          if (!res.ok) throw new Error("shell failed: HTTP " + res.status);
          const shell = await res.json();
          return (shell.projects || []).find((p) => p.workspaceRoot === workdir && !p.deletedAt) || null;
        };
        let project = await shellProject();
        if (!project) {
          const name = workdir.split("/").filter(Boolean).pop() || "project";
          const created = await fetch(base + "/api/projects/mutate", {
            method: "POST",
            headers: { ...auth, "content-type": "application/json" },
            body: JSON.stringify({ type: "project.create", commandId: crypto.randomUUID(), projectId: crypto.randomUUID(), title: name, workspaceRoot: workdir }),
          });
          if (!created.ok) throw new Error("project.create failed: HTTP " + created.status);
          for (let i = 0; i < 20 && !(project && project.repositoryIdentity); i++) {
            project = await shellProject();
            if (!(project && project.repositoryIdentity)) await new Promise((r) => setTimeout(r, 500));
          }
        }
        const listRefs = async () => {
          const tick = await fetch(base + "/api/auth/websocket-ticket/rpc", {
            method: "POST",
            headers: { authorization: "Bearer " + process.env.SMOKE_TOK },
          });
          if (!tick.ok) throw new Error("ws ticket failed: HTTP " + tick.status);
          const { ticket } = await tick.json();
          const ws = new WebSocket("ws://127.0.0.1:3773/ws?wsTicket=" + encodeURIComponent(ticket) + "&orchestrationProtocol=2");
          await new Promise((res, rej) => { ws.addEventListener("open", res); ws.addEventListener("error", () => rej(new Error("local t3 ws failed"))); });
          // The shell row is printed even when the refs cannot be read
          const exit = await new Promise((resolve, reject) => {
            const timer = setTimeout(() => reject(new Error("vcs.listRefs timed out")), 45000);
            ws.addEventListener("message", (ev) => {
              const raw = JSON.parse(String(ev.data));
              for (const f of Array.isArray(raw) ? raw : [raw]) {
                if (f._tag === "Ping") ws.send(JSON.stringify({ _tag: "Pong" }));
                else if (f._tag === "Exit" && String(f.requestId) === "1") { clearTimeout(timer); resolve(f.exit); }
              }
            });
            ws.send(JSON.stringify({ _tag: "Request", id: 1, tag: "vcs.listRefs", payload: { cwd: workdir }, headers: [] }));
          });
          ws.close();
          return exit;
        };
        const exit = await listRefs().catch((err) => {
          console.error("[bake] could not read the project refs from t3: " + err.message);
          return null;
        });
        console.log(JSON.stringify({
          ...(project ? { projectShell: project } : {}),
          ...(exit && exit._tag === "Success" ? { vcsRefs: exit.value } : {}),
        }));
        process.exit(0);
      })().catch((err) => { console.error("[bake] could not read the project from t3: " + err.message); process.exit(1); });
    ' | tail -n 1 || true)"
    echo "[bake] project default branch: ${default_branch:-unknown}; captured: $(printf '%s' "$project_capture" | grep -o '"projectShell"\|"vcsRefs"' | tr '\n' ' ')" >&2
  fi

  # Stop services and wipe per-VM userdata (DB, environment-id, tokens, logs, worktrees, settings)
  # while preserving cached provider/ACP tool binaries (`providers/`, `cache/`, `tools/`, `acp-registry/`)
  wipe_and_verify_clean

  DESC="$descriptor" SESS="$auth_session" VER="$ver" CAPTURE="$project_capture" BRANCH="$default_branch" node -e '
    let capture = {};
    try { capture = process.env.CAPTURE ? JSON.parse(process.env.CAPTURE) : {}; } catch { capture = {}; }
    const desc = JSON.parse(process.env.DESC);
    const rawVer = (process.env.VER || "").trim();
    const t3Version = rawVer && rawVer !== "unknown"
      ? rawVer
      : (typeof desc.serverVersion === "string" && desc.serverVersion ? "t3 v" + desc.serverVersion : "unknown");
    console.log(JSON.stringify({
      t3Version,
      descriptor: desc,
      authSession: JSON.parse(process.env.SESS || "{}"),
      ...(capture.projectShell ? { projectShell: capture.projectShell } : {}),
      ...(capture.vcsRefs ? { vcsRefs: capture.vcsRefs } : {}),
      ...(process.env.BRANCH ? { defaultBranch: process.env.BRANCH } : {}),
      cleaned: true,
    }));
  '
  exit 0
fi

# Write slot's permanent environment-id BEFORE t3 starts so HTTP descriptor AND WS subscribeServerConfig match!
if [ -n "${SLOT_ENV_ID:-}" ]; then
  if [ "$(cat "$userdata_dir/environment-id" 2>/dev/null || true)" != "$SLOT_ENV_ID" ]; then
    printf '%s\n' "$SLOT_ENV_ID" > "$userdata_dir/environment-id"
    restart_t3=1
  fi
fi

if [ -n "${SLOT_LABEL:-}" ]; then
  machine_info="PRETTY_HOSTNAME=$SLOT_LABEL"
  if [ "$(cat /etc/machine-info 2>/dev/null || true)" != "$machine_info" ]; then
    if [ "$supervisor_mode" != "1" ]; then
      echo "$machine_info" | sudo tee /etc/machine-info >/dev/null || true
      restart_t3=1
    # Supervisor hosts may lack passwordless sudo: restart only when the label actually changed
    elif echo "$machine_info" | sudo -n tee /etc/machine-info >/dev/null 2>&1; then
      restart_t3=1
    fi
  fi
fi

# Merge optional T3 settings template (providers, default model, runtime mode) & enable linked environments
settings="$userdata_dir/settings.json"
before_settings="$(cat "$settings" 2>/dev/null || true)"
node -e '
  const fs = require("fs");
  const target = process.argv[1];
  const tpl = process.argv[2];
  const cur = fs.existsSync(target) ? JSON.parse(fs.readFileSync(target, "utf8")) : {};
  const extra = fs.existsSync(tpl) ? JSON.parse(fs.readFileSync(tpl, "utf8")) : {};
  const merged = {
    ...cur,
    ...extra,
    providerInstances: { ...(cur.providerInstances || {}), ...(extra.providerInstances || {}) },
    mcpServers: { ...(cur.mcpServers || {}), ...(extra.mcpServers || {}) },
    linkedEnvironmentsEnabled: true,
  };
  fs.writeFileSync(target, JSON.stringify(merged, null, 2), { mode: 0o600 });
  if (fs.existsSync(tpl)) fs.unlinkSync(tpl);
' "$settings" "$sentinel_dir/t3-settings.json"
[ "$before_settings" = "$(cat "$settings")" ] || restart_t3=1

# Register zero-trust Sentinel MCP proxy servers (e.g. Composio / Klav / remote HTTP MCPs) in agent configs
if [ -f "$sentinel_dir/mcp-servers.json" ]; then
  node -e '
    const fs = require("fs");
    const os = require("os");
    const path = require("path");
    const manifestPath = process.argv[1];
    const servers = JSON.parse(fs.readFileSync(manifestPath, "utf8"));
    const home = os.homedir();
    if (Array.isArray(servers) && servers.length > 0) {
      // 1. Claude Code (~/.claude.json -> mcpServers)
      const claudePath = path.join(home, ".claude.json");
      let claude = {};
      try { if (fs.existsSync(claudePath)) claude = JSON.parse(fs.readFileSync(claudePath, "utf8")); } catch {}
      claude.mcpServers = { ...(claude.mcpServers || {}) };
      for (const s of servers) {
        claude.mcpServers[s.name] = { type: "http", url: s.url, headers: s.headers || {} };
      }
      fs.writeFileSync(claudePath, JSON.stringify(claude, null, 2), { mode: 0o600 });

      // 2. OpenCode (~/.config/opencode/opencode.json -> mcp)
      const ocDir = path.join(home, ".config", "opencode");
      const ocPath = path.join(ocDir, "opencode.json");
      let oc = {};
      try { if (fs.existsSync(ocPath)) oc = JSON.parse(fs.readFileSync(ocPath, "utf8")); } catch {}
      oc.mcp = { ...(oc.mcp || {}) };
      for (const s of servers) {
        oc.mcp[s.name] = { type: "remote", url: s.url, headers: s.headers || {}, enabled: true };
      }
      fs.mkdirSync(ocDir, { recursive: true, mode: 0o700 });
      fs.writeFileSync(ocPath, JSON.stringify(oc, null, 2), { mode: 0o600 });

      // 3. Codex (~/.codex/config.toml -> managed block for Sentinel MCP proxy servers)
      const codexDir = path.join(home, ".codex");
      const codexPath = path.join(codexDir, "config.toml");
      fs.mkdirSync(codexDir, { recursive: true, mode: 0o700 });
      let toml = fs.existsSync(codexPath) ? fs.readFileSync(codexPath, "utf8") : "";
      const begin = "# BEGIN t3-sentinel-mcp-proxy";
      const end = "# END t3-sentinel-mcp-proxy";
      const re = new RegExp(`\\n?${begin}[\\s\\S]*?${end}\\n?`, "g");
      toml = toml.replace(re, "");
      const esc = (v) => JSON.stringify(String(v));
      const lines = [begin];
      for (const s of servers) {
        lines.push(`[mcp_servers.${esc(s.name)}]`);
        lines.push(`url = ${esc(s.url)}`);
        const hdrs = Object.entries(s.headers || {}).map(([k, v]) => `${esc(k)} = ${esc(v)}`).join(", ");
        if (hdrs) lines.push(`http_headers = { ${hdrs} }`);
      }
      lines.push(end);
      fs.writeFileSync(codexPath, (toml.trimEnd() ? toml.trimEnd() + "\n\n" : "") + lines.join("\n") + "\n", { mode: 0o600 });
    }
    fs.unlinkSync(manifestPath);
  ' "$sentinel_dir/mcp-servers.json"
fi

# Install provider sign-ins staged by sentinel (fresh VMs only), then drop the staging copies
staged_sessions="$sentinel_dir/provider-sessions"
if [ -d "$staged_sessions" ]; then
  while IFS= read -r -d '' staged; do
    # Staging mirrors $HOME (e.g. .t3/userdata/providers/..., .local/share/devin/credentials.toml).
    # Older sentinels staged paths relative to ~/.t3/userdata (providers/...): keep installing those there.
    rel="${staged#"$staged_sessions"/}"
    case "$rel" in
      .*) dest="$HOME/$rel" ;;
      *) dest="$userdata_dir/$rel" ;;
    esac
    if ! cmp -s "$staged" "$dest"; then
      (umask 077 && mkdir -p "$(dirname "$dest")")
      install -m 600 "$staged" "$dest"
      restart_t3=1
    fi
  done < <(find "$staged_sessions" -type f -print0)
  rm -rf "$staged_sessions"
fi

if [ "$supervisor_mode" = "1" ] || [ "$t3_binary_changed" = "1" ] || [ ! -f "$units/t3code.service" ]; then
  t3_service_install
fi
if [ -f "$HOME/.klav-forward/env.systemd" ]; then
  # Supervisor loops source this file themselves before each start
  if [ "$supervisor_mode" != "1" ]; then
    mkdir -p "$units/t3code.service.d"
    printf '[Service]\nEnvironmentFile=-%%h/.klav-forward/env.systemd\n' > "$units/t3code.service.d/klav-env.conf"
  fi
  restart_t3=1
fi
if [ -n "${T3_PREVIEW_ALLOWED_HOSTS:-}" ]; then
  preview_env_file="$sentinel_dir/preview.env"
  new_preview_env="__VITE_ADDITIONAL_SERVER_ALLOWED_HOSTS=${T3_PREVIEW_ALLOWED_HOSTS}"
  if [ ! -f "$preview_env_file" ] || [ "$(cat "$preview_env_file" 2>/dev/null || true)" != "$new_preview_env" ]; then
    printf '%s\n' "$new_preview_env" > "$preview_env_file"
    chmod 600 "$preview_env_file"
    restart_t3=1
  fi
  if [ "$supervisor_mode" != "1" ]; then
    mkdir -p "$units/t3code.service.d"
    dropin="$units/t3code.service.d/preview-env.conf"
    new_dropin="[Service]
EnvironmentFile=-%h/.t3-sentinel/preview.env"
    if [ ! -f "$dropin" ] || [ "$(cat "$dropin" 2>/dev/null || true)" != "$new_dropin" ]; then
      printf '%s\n' "$new_dropin" > "$dropin"
      restart_t3=1
    fi
  fi
  for rc_file in "$HOME/.profile" "$HOME/.bashrc"; do
    if [ ! -f "$rc_file" ] || ! grep -q "t3-sentinel-preview-env" "$rc_file" 2>/dev/null; then
      printf '\n# t3-sentinel-preview-env\n[ -f "$HOME/.t3-sentinel/preview.env" ] && { set -a; . "$HOME/.t3-sentinel/preview.env"; set +a; }\n' >> "$rc_file"
    fi
  done
fi
t3_service_reload
t3_service_is_active || restart_t3=1
if [ "$restart_t3" != "0" ]; then
  t3_service_restart
fi
wait_for_t3

# Providers without snapshots: install the configured runtimes now that T3 is up (not fatal)
if [ "$BAKE_CLEAN" != "1" ] && { [ -n "${T3_PREPARE_ACP_AGENTS:-}" ] || [ -n "${T3_INSTALL_PROVIDERS:-}" ]; }; then
  setup_token="$(timeout 30 "$t3" auth session issue --token-only --ttl 1h --label boot-provider-setup 2>/dev/null || true)"
  if [ -z "$setup_token" ]; then
    echo "[provision] could not issue a token for provider runtime setup; skipping" >&2
  elif ! run_provider_setup "$setup_token" >&2; then
    echo "[provision] provider runtime setup failed (continuing without it)" >&2
  fi
  unset setup_token
fi

# Optionally register project via official `t3 project add` CLI (fallback handled by sentinel if unavailable)
if [ -n "${PROJECT_WORKDIR:-}" ] && [ -n "${PROJECT_TITLE:-}" ]; then
  "$t3" project add "$PROJECT_WORKDIR" --title "$PROJECT_TITLE" >/dev/null 2>&1 || true
fi

# Configure & start watchdog using secrets uploaded to ~/.t3-sentinel/boot-secrets.json
if [ -f "$sentinel_dir/boot-secrets.json" ] && [ -f "$sentinel_dir/watchdog.mjs" ]; then
  watchdog_token="$("$t3" auth session issue --token-only --ttl 3650d --label t3-sentinel-watchdog --scope orchestration:read)"
  TOK="$watchdog_token" node -e '
    const fs = require("fs");
    const boot = JSON.parse(fs.readFileSync(process.argv[1], "utf8"));
    fs.writeFileSync(process.argv[2], JSON.stringify({ ...boot, t3Token: process.env.TOK }, null, 2), { mode: 0o600 });
    fs.unlinkSync(process.argv[1]);
  ' "$sentinel_dir/boot-secrets.json" "$sentinel_dir/watchdog.json"

  if [ "$supervisor_mode" = "1" ]; then
    # shellcheck disable=SC2016 # $HOME expands in the watchdog's own login shell
    write_supervisor watchdog "$sentinel_dir/watchdog.log" bash -lc 'exec node --no-warnings "$HOME/.t3-sentinel/watchdog.mjs"'
    if sup_running watchdog; then sup_kill_child watchdog; else sup_start watchdog; fi
  else
  cat >"$units/t3-sentinel-watchdog.service" <<'UNIT'
[Unit]
Description=t3-boat-sentinel watchdog (reports idle/archive/heartbeats to sentinel)
After=t3code.service

[Service]
ExecStart=/bin/bash -lc 'exec node --no-warnings %h/.t3-sentinel/watchdog.mjs'
Restart=always
RestartSec=5
StandardOutput=append:%h/.t3-sentinel/watchdog.log
StandardError=append:%h/.t3-sentinel/watchdog.log

[Install]
WantedBy=default.target
UNIT
  systemctl --user daemon-reload
  systemctl --user enable t3-sentinel-watchdog.service >/dev/null 2>&1
  systemctl --user restart t3-sentinel-watchdog.service
  fi
fi

upstream_token=""
if [ "$MINT_UPSTREAM_TOKEN" = "1" ]; then
  upstream_token="$("$t3" auth session issue --token-only --ttl 3650d --label t3-sentinel)"
fi

descriptor="$(curl -sf http://127.0.0.1:3773/.well-known/t3/environment)"
auth_session="{}"
if [ -n "$upstream_token" ]; then
  auth_session="$(curl -sf -H "Authorization: Bearer $upstream_token" http://127.0.0.1:3773/api/auth/session || echo '{}')"
fi
ver="$("$t3" --version 2>/dev/null || echo unknown)"

# Provision marker for providers that resume stopped VMs without systemd (Celesto's `resume` checks it)
if [ "$supervisor_mode" = "1" ]; then
  date -u +%Y-%m-%dT%H:%M:%SZ >"$sentinel_dir/provisioned"
fi

DESC="$descriptor" SESS="$auth_session" TOK="$upstream_token" VER="$ver" node -e '
  const desc = JSON.parse(process.env.DESC);
  const out = {
    environmentId: desc.environmentId,
    descriptor: desc,
    authSession: JSON.parse(process.env.SESS || "{}"),
    t3Version: process.env.VER,
  };
  if (process.env.TOK) out.upstreamToken = process.env.TOK;
  console.log(JSON.stringify(out));
'
