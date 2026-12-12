#!/usr/bin/env bash
# Roll back from the Rust stack to the Go systemd user units on Linux.
#
#   scripts/rollback-go-stack.sh [--what-if] [--keep-rust]
#
# Reads <RUST_ROUTER_HOME>/takeover.units written by start-rust-stack.sh,
# stops only the Rust processes recorded in the wrouter/gateway/panel pid
# files, re-enables and starts the Go units that were active before the
# cutover, and waits for 8787/9001. It never edits a config or a unit file and
# never kills a process whose executable is not the recorded Rust binary.
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
home_dir=${RUST_ROUTER_HOME:-$HOME/.local/share/rust-router}
what_if=0
keep_rust=0
for arg in "$@"; do
  case "$arg" in
    --what-if) what_if=1 ;;
    --keep-rust) keep_rust=1 ;;
    -h|--help) sed -n '2,10p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "usage: $0 [--what-if] [--keep-rust]" >&2; exit 2 ;;
  esac
done

takeover_file=$home_dir/takeover.units
if [ ! -f "$takeover_file" ]; then
  echo "no takeover record at $takeover_file; refusing to guess how to start the Go stack" >&2
  echo "start the Go units through systemctl --user, or use the Windows rollback script on Windows" >&2
  exit 2
fi
release=
if [ -f "$home_dir/takeover.release" ]; then
  release=$(cat "$home_dir/takeover.release")
fi
if [ -z "$release" ]; then
  release=${RR_RELEASE_DIR:-$repo/target/release}
fi

systemctl_user() {
  if command -v systemctl >/dev/null 2>&1; then
    systemctl --user "$@"
  else
    echo "systemctl --user is unavailable" >&2
    return 127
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

stop_rust() {
  local name pid_file pid actual expected
  for name in arouter wrouter panel; do
    case "$name" in
      arouter) pid_file=$home_dir/gateway/arouter.pid ;;
      wrouter) pid_file=$home_dir/warp/wrouter.pid ;;
      panel) pid_file=$home_dir/gateway/panel.pid ;;
    esac
    [ -f "$pid_file" ] || continue
    pid=$(cat "$pid_file" 2>/dev/null || true)
    case "$pid" in ''|*[!0-9]*) [ "$what_if" = 1 ] || rm -f "$pid_file"; continue ;; esac
    if [ ! -e "/proc/$pid/exe" ]; then
      [ "$what_if" = 1 ] || rm -f "$pid_file"
      continue
    fi
    expected=$release/$name
    actual=$(readlink -f "/proc/$pid/exe" 2>/dev/null || true)
    if [ "$actual" != "$(readlink -f "$expected" 2>/dev/null || printf '%s' "$expected")" ]; then
      echo "pid $pid ($name) is $actual, not $expected; not stopping it" >&2
      continue
    fi
    echo "stopping rust $name pid=$pid"
    if [ "$what_if" = 0 ]; then
      kill "$pid" 2>/dev/null || true
      rm -f "$pid_file"
    fi
  done
}

if [ "$keep_rust" = 0 ]; then
  stop_rust
  if [ "$what_if" = 0 ]; then
    sleep 0.5
  fi
fi

if [ "$what_if" = 0 ]; then
  systemctl_user daemon-reload >/dev/null 2>&1 || true
fi

# Restore exact enable state and start the units that were active. The file
# format is: unit<TAB>is-enabled<TAB>is-active.
while IFS=$'\t' read -r unit enabled active; do
  [ -n "$unit" ] || continue
  echo "restoring Go unit $unit (enabled=$enabled active=$active)"
  if [ "$what_if" = 1 ]; then
    case "$enabled" in
      enabled|enabled-runtime) echo "  would enable $unit" ;;
    esac
    case "$active" in
      active|activating|reloading) echo "  would start $unit" ;;
    esac
    continue
  fi
  case "$enabled" in
    enabled|enabled-runtime) systemctl_user enable "$unit" >/dev/null 2>&1 || true ;;
  esac
  case "$active" in
    active|activating|reloading) systemctl_user start "$unit" >/dev/null 2>&1 || true ;;
  esac
done <"$takeover_file"

if [ "$what_if" = 1 ]; then
  echo "what-if: no process was stopped and no unit was changed"
  exit 0
fi

# If the active units were not the daemons themselves, start the two main
# units when they were recorded. This keeps the rollback honest: a recorded
# unit that was inactive is not started unless it is the main daemon.
for main in ai-router.service warp-router.service; do
  if grep -qE "^${main}[[:space:]]" "$takeover_file"; then
    active=$(awk -F'\t' -v u="$main" '$1==u {print $3}' "$takeover_file")
    case "$active" in active|activating|reloading) : ;; *) systemctl_user start "$main" >/dev/null 2>&1 || true ;; esac
  fi
done

ok=0
for _ in $(seq 1 120); do
  if port_listening 8787 && port_listening 9001; then ok=1; break; fi
  sleep 0.5
done
if [ "$ok" = 1 ]; then
  echo "go stack up: warp-router :8787  ai-router :9001"
else
  echo "Go listeners did not both come up; inspect: journalctl --user -u ai-router -u warp-router -n 100 --no-pager" >&2
  exit 1
fi
