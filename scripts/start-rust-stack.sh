#!/usr/bin/env bash
# Start the one-process Rust router stack on Linux and take over the live block.
#
#   RR_LINUX_TAKEOVER=1 scripts/start-rust-stack.sh [--no-panel]
#   RR_LINUX_TAKEOVER=1 scripts/start-rust-stack.sh --preflight
#
# This is the supported Linux cutover path. With RR_LINUX_TAKEOVER=1 it:
#   1. discovers the Go ai-router/warp-router systemd user units and timers
#      installed on the host, records their enable/active state in
#      <home>/takeover.units, then disables and stops them;
#   2. refuses if anything still holds 8787 or 9001 (raw Go processes are not
#      killed automatically; stop those through their own owner first);
#   3. copies the Go configs into <home>/config and starts wrouter on 8787,
#      arouter on 9001 (UI 9002) and the native panel from <release>.
#
# Rollback: scripts/rollback-go-stack.sh restores the recorded units and starts
# the Go daemons again. The systemd units under packaging/linux are the
# post-cutover service path; this script is for the migration window.
#
# Environment overrides:
#   RR_RELEASE_DIR     directory with wrouter/arouter/panel (default target/release)
#   WARP_CONFIG        Go warp-router config.yaml
#   AI_CONFIG          Go ai-router config.yaml
#   WARP_ACCOUNTS      WARP identity directory
#   RUST_ROUTER_HOME   runtime dir (default ~/.local/share/rust-router)
#   RR_GO_EXTRA_UNITS  extra guard unit names, space separated
# A raw Go daemon that no unit owns is never killed: stop its owner yourself.
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
release=${RR_RELEASE_DIR:-$repo/target/release}
home_dir=${RUST_ROUTER_HOME:-$HOME/.local/share/rust-router}
warp_config=${WARP_CONFIG:-$HOME/.config/warp-router/config.yaml}
ai_config=${AI_CONFIG:-$HOME/.config/ai-router/config.yaml}
accounts=${WARP_ACCOUNTS:-$HOME/.local/share/warp-router/accounts}
state=$home_dir/warp
ai_state=$home_dir/gateway
logs=$home_dir/logs
panel=1
preflight=0

for arg in "$@"; do
  case "$arg" in
    --no-panel) panel=0 ;;
    --preflight) preflight=1 ;;
    *) echo "usage: RR_LINUX_TAKEOVER=1 $0 [--no-panel|--preflight]" >&2; exit 2 ;;
  esac
done

if [ "$preflight" != 1 ] && [ "${RR_LINUX_TAKEOVER:-}" != "1" ]; then
  echo "refusing to bind live ports: set RR_LINUX_TAKEOVER=1 after reading the cutover steps (--preflight is read-only)" >&2
  exit 2
fi

systemctl_user() {
  if command -v systemctl >/dev/null 2>&1; then
    systemctl --user "$@"
  else
    return 127
  fi
}

# Discover the Go user units without a hardcoded vendor list. Anything named
# ai-router* or warp-router* is a candidate; rust-router-* is our own and is
# excluded by the prefix. RR_GO_EXTRA_UNITS covers renamed guard units.
discover_go_units() {
  {
    if command -v systemctl >/dev/null 2>&1; then
      systemctl --user list-unit-files --type=service --type=timer --no-legend 2>/dev/null \
        | awk '{print $1}' \
        | grep -E '^(ai-router|warp-router)([.-]|$)' || true
    fi
    for unit in ${RR_GO_EXTRA_UNITS:-}; do
      printf '%s\n' "$unit"
    done
  } | grep -v '^rust-router' | sort -u
}

# A unit that is enabled or active can resurrect the Go daemons; record its
# exact prior state so rollback restores that state, not a guessed one. The
# record is replaced atomically and only exists when at least one unit was
# neutralized; an empty record would make rollback wait for a stack it cannot
# start.
neutralize_units() {
  local takeover_file=$home_dir/takeover.units
  local tmp="$home_dir/takeover.units.tmp.$$"
  local unit enabled active
  if [ "$preflight" = 0 ]; then
    mkdir -p "$home_dir"
    : >"$tmp"
  fi
  if ! command -v systemctl >/dev/null 2>&1; then
    if [ "$preflight" = 0 ]; then
      rm -f "$takeover_file" "$tmp"
    fi
    echo "systemctl not found: no systemd user units to neutralize" >&2
    return 0
  fi
  while IFS= read -r unit; do
    [ -n "$unit" ] || continue
    enabled=$(systemctl --user is-enabled "$unit" 2>/dev/null || true)
    active=$(systemctl --user is-active "$unit" 2>/dev/null || true)
    if [ "$enabled" = "enabled" ] || [ "$active" = "active" ] || [ "$active" = "activating" ] || [ "$active" = "reloading" ]; then
      if [ "$preflight" = 1 ]; then
        echo "would neutralize $unit (enabled=$enabled active=$active)"
        continue
      fi
      printf '%s\t%s\t%s\n' "$unit" "${enabled:-unknown}" "${active:-unknown}" >>"$tmp"
      echo "neutralizing systemd user unit $unit (enabled=$enabled active=$active)"
      systemctl --user disable --now "$unit" >/dev/null 2>&1 \
        || { systemctl --user disable "$unit" >/dev/null 2>&1 || true; systemctl --user stop "$unit" >/dev/null 2>&1 || true; }
    fi
  done < <(discover_go_units)
  if [ "$preflight" = 1 ]; then
    return 0
  fi
  if [ -s "$tmp" ]; then
    mv -f "$tmp" "$takeover_file"
    echo "recorded $takeover_file; scripts/rollback-go-stack.sh restores these units"
  else
    rm -f "$tmp" "$takeover_file"
    echo "no enabled/active Go user units recorded; rollback will only work if the Go stack is started through its owner" >&2
  fi
}

port_listening() {
  local port=$1
  if command -v ss >/dev/null 2>&1; then
    ss -ltn 2>/dev/null | awk '{print $4}' | grep -qE "[:.]${port}$"
  else
    (exec 3<>"/dev/tcp/127.0.0.1/$port") 2>/dev/null
  fi
}

# A raw Go daemon is not killed just because it holds a port: the Windows
# script restricts itself to installed binaries, and on Linux the safe owner is
# the service manager. Refuse and name the owner instead.
port_owner() {
  local port=$1
  if command -v ss >/dev/null 2>&1; then
    ss -ltnp 2>/dev/null | awk -v p=":$port" '$4 ~ p"$" {print $0; found=1} END {exit !found}' || true
  fi
}

for exe in wrouter arouter; do
  test -x "$release/$exe" || { echo "missing $release/$exe (build: cargo build --release -p wrouter -p arouter -p panel)" >&2; exit 2; }
done
test -f "$warp_config" || { echo "missing $warp_config" >&2; exit 2; }
test -f "$ai_config" || { echo "missing $ai_config" >&2; exit 2; }

runtime_warp=$home_dir/config/wrouter.yaml
runtime_ai=$home_dir/config/arouter.yaml

token() { awk -v re="$2" '$0 ~ re { sub(/^[^:]*:[[:space:]]*/, ""); gsub(/["'\'']/, ""); print; exit }' "$1"; }
pool_token=$(token "$warp_config" '^[[:space:]]*auth_token:')
admin_token=$(token "$ai_config" '^admin_token:')
test -n "$pool_token" && test -n "$admin_token" || { echo "token not found in config" >&2; exit 2; }

if grep -q 'enc:v1:' "$ai_config" 2>/dev/null && [ -z "${STORAGE_ENCRYPTION_KEY:-}" ]; then
  echo 'config contains enc:v1 provider keys but STORAGE_ENCRYPTION_KEY is not set' >&2
  exit 2
fi

if [ "$preflight" = 1 ]; then
  neutralize_units
  for port in 8787 9001; do
    if port_listening "$port"; then
      echo "preflight: port $port is currently held: $(port_owner "$port")"
    else
      echo "preflight: port $port is free"
    fi
  done
  echo "preflight: units would be recorded in $home_dir/takeover.units"
  echo "preflight: would copy $warp_config -> $runtime_warp and $ai_config -> $runtime_ai"
  echo "preflight: would start $release/wrouter and $release/arouter, panel=$panel"
  echo "preflight: no process was stopped, no listener was bound, no file was written"
  exit 0
fi

neutralize_units

for port in 8787 9001; do
  if port_listening "$port"; then
    owner=$(port_owner "$port")
    echo "port $port is still held after unit neutralization${owner:+: $owner}" >&2
    echo "a raw daemon is never killed by this script; stop its owner, then rerun" >&2
    exit 2
  fi
done

mkdir -p "$state" "$ai_state" "$logs" "$home_dir/config"
cp -f "$warp_config" "$runtime_warp"
printf 'driver: warp\naccounts_dir: %s\n' "$accounts" >>"$runtime_warp"
cp -f "$ai_config" "$runtime_ai"
printf '%s\n' "$release" >"$home_dir/takeover.release"

export STORAGE_ENCRYPTION_KEY=${STORAGE_ENCRYPTION_KEY:-}
export WROUTER_ALLOW_LIVE_PORTS=1
nohup "$release/wrouter" --config "$runtime_warp" --data-root "$state" --allow-live-ports \
  >"$logs/wrouter.out.log" 2>"$logs/wrouter.err.log" &
wrouter_pid=$!
echo "$wrouter_pid" >"$state/wrouter.pid"

ready=0
for _ in $(seq 1 120); do
  if curl -fsS -H "Authorization: Bearer $pool_token" http://127.0.0.1:8787/api/v1/health >/dev/null 2>&1; then ready=1; break; fi
  sleep 0.5
done
if [ "$ready" != 1 ]; then
  kill "$wrouter_pid" 2>/dev/null || true
  rm -f "$state/wrouter.pid"
  echo "wrouter did not become ready; see $logs/wrouter.err.log" >&2
  exit 2
fi

export AROUTER_ALLOW_LIVE_PORTS=1
export AROUTER_UI_TOKEN=$admin_token AROUTER_ADMIN_TOKEN=$admin_token
nohup "$release/arouter" --config "$runtime_ai" --listen 127.0.0.1:9001 --ui-listen 127.0.0.1:9002 \
  --data-root "$ai_state" --pool-url http://127.0.0.1:8787 --pool-token "$pool_token" --no-mock --allow-live-ports \
  >"$logs/arouter.out.log" 2>"$logs/arouter.err.log" &
arouter_pid=$!
echo "$arouter_pid" >"$ai_state/arouter.pid"

ready=0
for _ in $(seq 1 120); do
  if curl -fsS -H "Authorization: Bearer $admin_token" http://127.0.0.1:9002/api/v1/ui/snapshot >/dev/null 2>&1; then ready=1; break; fi
  sleep 0.5
done
if [ "$ready" != 1 ]; then
  kill "$arouter_pid" "$wrouter_pid" 2>/dev/null || true
  rm -f "$ai_state/arouter.pid" "$state/wrouter.pid"
  echo "gateway UI did not become ready; see $logs/arouter.err.log" >&2
  exit 2
fi

if [ "$panel" = 1 ] && [ -x "$release/panel" ]; then
  nohup "$release/panel" --api http://127.0.0.1:9002 --token "$admin_token" \
    --pool-api http://127.0.0.1:8787 --pool-token "$pool_token" \
    --stack-script "$repo/scripts/start-rust-stack.sh" \
    >"$logs/panel.out.log" 2>"$logs/panel.err.log" &
  echo $! >"$ai_state/panel.pid"
fi

echo "rust stack up: wrouter :8787  gateway :9001  ui :9002  logs $logs"
echo "rollback: $repo/scripts/rollback-go-stack.sh"
