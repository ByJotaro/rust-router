#!/usr/bin/env bash
# Start/stop the rust-router daemons for an interactive login session.
# Tests/examples must stay on the test port block in docs/PORTS.md.
set -euo pipefail

usage() {
  echo "usage: $0 [--no-panel] [--stop] [--config-dir DIR] [--release-dir DIR]" >&2
  exit 2
}

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
config_dir=${RR_CONFIG_DIR:-${XDG_CONFIG_HOME:-$HOME/.config}/rust-router}
release_dir=${RR_RELEASE_DIR:-}
home_dir=${RUST_ROUTER_HOME:-$HOME/.local/share/rust-router}
stop=0

while [ "$#" -gt 0 ]; do
  case "$1" in
    --no-panel) shift ;;
    --stop) stop=1; shift ;;
    --config-dir) [ "$#" -ge 2 ] || usage; config_dir=$2; shift 2 ;;
    --release-dir) [ "$#" -ge 2 ] || usage; release_dir=$2; shift 2 ;;
    -h|--help) usage ;;
    *) usage ;;
  esac
done

if [ -z "$release_dir" ]; then
  if [ -x "$repo/dist/wrouter" ]; then
    release_dir=$repo/dist
  else
    release_dir=$repo/target/release
  fi
fi

wrouter=$release_dir/wrouter
arouter=$release_dir/arouter
wrouter_data=$home_dir/wrouter
arouter_data=$home_dir/arouter
logs=$home_dir/logs

stop_owned() {
  local name=$1 exe=$2 pid_file=$home_dir/$1.pid
  [ -f "$pid_file" ] || return 0
  read -r pid exe_recorded < "$pid_file" || true
  if [ -n "${pid:-}" ] && [ -d "/proc/$pid" ]; then
    local actual
    actual=$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)
    if [ "$actual" = "$(readlink -f "$exe" 2>/dev/null || echo "$exe")" ]; then
      kill "$pid" 2>/dev/null || true
      echo "stopped $name (pid $pid)"
    else
      echo "pid $pid is not the recorded $name binary; leaving it running" >&2
    fi
  fi
  rm -f "$pid_file"
}

if [ "$stop" = 1 ]; then
  stop_owned arouter "$arouter"
  stop_owned wrouter "$wrouter"
  rm -f "$home_dir/pids.json"
  exit 0
fi

for file in "$wrouter" "$arouter" "$config_dir/wrouter.yaml" "$config_dir/arouter.yaml"; do
  [ -e "$file" ] || { echo "missing $file; build the workspace and place configs in $config_dir" >&2; exit 1; }
done
[ -x "$wrouter" ] && [ -x "$arouter" ] || { echo "release binaries are not executable in $release_dir" >&2; exit 1; }

if [ -f "$config_dir/router.env" ]; then
  set -a
  # shellcheck disable=SC1090
  . "$config_dir/router.env"
  set +a
fi

mkdir -p "$wrouter_data" "$arouter_data" "$logs"
nohup "$wrouter" --config "$config_dir/wrouter.yaml" --data-root "$wrouter_data" --allow-live-ports \
  >"$logs/wrouter.out.log" 2>"$logs/wrouter.err.log" &
wrouter_pid=$!
printf '%s %s\n' "$wrouter_pid" "$wrouter" > "$home_dir/wrouter.pid"

arouter_args=(--config "$config_dir/arouter.yaml" --data-root "$arouter_data" --no-mock --allow-live-ports)
if [ -n "${WROUTER_TOKEN:-}" ]; then
  arouter_args+=(--pool-url "${RR_POOL_URL:-http://127.0.0.1:8787}" --pool-token "$WROUTER_TOKEN")
fi
nohup "$arouter" "${arouter_args[@]}" \
  >"$logs/arouter.out.log" 2>"$logs/arouter.err.log" &
arouter_pid=$!
printf '%s %s\n' "$arouter_pid" "$arouter" > "$home_dir/arouter.pid"

printf '{"wrouter":%s,"arouter":%s}\n' "$wrouter_pid" "$arouter_pid" > "$home_dir/pids.json"
echo "started wrouter pid=$wrouter_pid, arouter pid=$arouter_pid"
echo "configs: $config_dir; logs: $logs"
