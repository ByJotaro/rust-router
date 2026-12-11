#!/usr/bin/env bash
# Start the one-process Rust router stack on Linux.
#
#   RR_LINUX_TAKEOVER=1 scripts/start-rust-stack.sh [--no-panel]
#
# This script binds the live ports. It does NOT stop Go daemons, their systemd
# units or guard timers: the operator must do that first. It refuses to run
# without RR_LINUX_TAKEOVER=1 so an accidental start cannot race a live stack.
#
# Environment overrides:
#   RR_RELEASE_DIR  directory with wrouter/arouter/panel (default target/release)
#   WARP_CONFIG     Go warp-router config.yaml
#   AI_CONFIG       Go ai-router config.yaml
#   WARP_ACCOUNTS   WARP identity directory
#   RUST_ROUTER_HOME runtime dir (default ~/.local/share/rust-router)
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

for arg in "$@"; do
  case "$arg" in
    --no-panel) panel=0 ;;
    *) echo "usage: RR_LINUX_TAKEOVER=1 $0 [--no-panel]" >&2; exit 2 ;;
  esac
done

if [ "${RR_LINUX_TAKEOVER:-}" != "1" ]; then
  echo "refusing to bind live ports: set RR_LINUX_TAKEOVER=1 after stopping the Go stack, its systemd units and guards" >&2
  exit 2
fi
if command -v systemctl >/dev/null 2>&1; then
  for unit in ai-router warp-router; do
    if systemctl --user is-active --quiet "$unit" 2>/dev/null; then
      echo "systemd user unit $unit is active; stop it before cutover" >&2
      exit 2
    fi
  done
fi
for exe in wrouter arouter; do
  test -x "$release/$exe" || { echo "missing $release/$exe (build: cargo build --release -p wrouter -p arouter -p panel)" >&2; exit 2; }
done
test -f "$warp_config" || { echo "missing $warp_config" >&2; exit 2; }
test -f "$ai_config" || { echo "missing $ai_config" >&2; exit 2; }
mkdir -p "$state" "$ai_state" "$logs"

runtime_warp=$home_dir/config.yaml
cp -f "$warp_config" "$runtime_warp"
printf 'driver: warp\naccounts_dir: %s\n' "$accounts" >> "$runtime_warp"

token() { awk -v re="$2" '$0 ~ re { sub(/^[^:]*:[[:space:]]*/, ""); gsub(/["'\'']/, ""); print; exit }' "$1"; }
pool_token=$(token "$warp_config" '^[[:space:]]*auth_token:')
admin_token=$(token "$ai_config" '^admin_token:')
test -n "$pool_token" && test -n "$admin_token" || { echo "token not found in config" >&2; exit 2; }

if grep -q 'enc:v1:' "$ai_config" 2>/dev/null && [ -z "${STORAGE_ENCRYPTION_KEY:-}" ]; then
  echo 'config contains enc:v1 provider keys but STORAGE_ENCRYPTION_KEY is not set' >&2
  exit 2
fi

if ss -ltn 2>/dev/null | grep -qE ':(8787|9001)[[:space:]]'; then
  echo "port 8787 or 9001 already in use; stop the old daemons first" >&2
  exit 2
fi

export STORAGE_ENCRYPTION_KEY=${STORAGE_ENCRYPTION_KEY:-}
export WROUTER_ALLOW_LIVE_PORTS=1
nohup "$release/wrouter" --config "$runtime_warp" --data-root "$state" --allow-live-ports \
  >"$logs/wrouter.out.log" 2>"$logs/wrouter.err.log" &
echo $! >"$state/wrouter.pid"

for _ in $(seq 1 120); do
  if curl -fsS -H "Authorization: Bearer $pool_token" http://127.0.0.1:8787/api/v1/health >/dev/null 2>&1; then break; fi
  sleep 0.5
done
curl -fsS -H "Authorization: Bearer $pool_token" http://127.0.0.1:8787/api/v1/health >/dev/null || {
  echo "wrouter did not become ready; see $logs/wrouter.err.log" >&2; exit 2; }

export AROUTER_ALLOW_LIVE_PORTS=1
export AROUTER_UI_TOKEN=$admin_token AROUTER_ADMIN_TOKEN=$admin_token
nohup "$release/arouter" --config "$ai_config" --listen 127.0.0.1:9001 --ui-listen 127.0.0.1:9002 \
  --data-root "$ai_state" --pool-url http://127.0.0.1:8787 --pool-token "$pool_token" --no-mock \
  >"$logs/arouter.out.log" 2>"$logs/arouter.err.log" &
echo $! >"$ai_state/arouter.pid"

for _ in $(seq 1 120); do
  if curl -fsS -H "Authorization: Bearer $admin_token" http://127.0.0.1:9002/api/v1/ui/snapshot >/dev/null 2>&1; then break; fi
  sleep 0.5
done
curl -fsS -H "Authorization: Bearer $admin_token" http://127.0.0.1:9002/api/v1/ui/snapshot >/dev/null || {
  echo "gateway UI did not become ready; see $logs/arouter.err.log" >&2; exit 2; }

if [ "$panel" = 1 ] && [ -x "$release/panel" ]; then
  nohup "$release/panel" --api http://127.0.0.1:9002 --token "$admin_token" \
    --pool-api http://127.0.0.1:8787 --pool-token "$pool_token" \
    --stack-script "$repo/scripts/start-rust-stack.sh" \
    >"$logs/panel.out.log" 2>"$logs/panel.err.log" &
  echo $! >"$ai_state/panel.pid"
fi

echo "rust stack up: wrouter :8787  gateway :9001  ui :9002  logs $logs"
