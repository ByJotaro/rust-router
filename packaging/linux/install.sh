#!/usr/bin/env bash
# Install rust-router on Linux as systemd user units plus a desktop entry.
#
#   packaging/linux/install.sh [--prefix DIR] [--release-dir DIR] [--enable] [--autostart]
#   packaging/linux/install.sh --uninstall
#
# Defaults:
#   binaries      ~/.local/bin/{wrouter,arouter,panel,rust-router-panel}
#   units         ~/.config/systemd/user/rust-router-{wrouter,arouter,panel}.service
#   config        ~/.config/rust-router/{wrouter.yaml,arouter.yaml,router.env}
#   runtime state ~/.local/share/rust-router/{wrouter,arouter}
#   desktop entry ~/.local/share/applications/rust-router.desktop
#   autostart     ~/.config/autostart/rust-router-panel.desktop (with --autostart)
#
# Existing configs and router.env are never overwritten. --uninstall removes
# only installed programs, units and desktop files; config, credentials and
# runtime state stay in place. This script never starts a daemon unless
# --enable is given, and never touches a live stack started by another path.
set -euo pipefail

script_dir=$(cd -P "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd -P "$script_dir/../.." && pwd)
prefix=${PREFIX:-$HOME/.local}
release_dir=${RR_RELEASE_DIR:-}
do_enable=0
do_autostart=0
do_uninstall=0
prefix_explicit=0

usage() {
  sed -n '2,22p' "$0" | sed 's/^# \{0,1\}//'
}

while [ $# -gt 0 ]; do
  case "$1" in
    --prefix)
      [ $# -ge 2 ] || { echo "--prefix needs a directory" >&2; exit 2; }
      prefix=$2
      prefix_explicit=1
      shift 2
      ;;
    --prefix=*)
      prefix=${1#--prefix=}
      prefix_explicit=1
      shift
      ;;
    --release-dir)
      [ $# -ge 2 ] || { echo "--release-dir needs a directory" >&2; exit 2; }
      release_dir=$2
      shift 2
      ;;
    --release-dir=*)
      release_dir=${1#--release-dir=}
      shift
      ;;
    --enable) do_enable=1; shift ;;
    --autostart) do_autostart=1; shift ;;
    --uninstall) do_uninstall=1; shift ;;
    -h|--help) usage; exit 0 ;;
    *) echo "unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

state_dir=${XDG_DATA_HOME:-$HOME/.local/share}/rust-router
# --uninstall reuses the prefix recorded by the install when no explicit
# --prefix is given, so a custom prefix is not silently left behind.
if [ "$do_uninstall" = 1 ] && [ "$prefix_explicit" = 0 ] && [ -f "$state_dir/install.prefix" ]; then
  prefix=$(cat "$state_dir/install.prefix")
fi
bindir=$prefix/bin
config_dir=${XDG_CONFIG_HOME:-$HOME/.config}/rust-router
unit_dir=${XDG_CONFIG_HOME:-$HOME/.config}/systemd/user
desktop_dir=${XDG_DATA_HOME:-$HOME/.local/share}/applications
autostart_dir=${XDG_CONFIG_HOME:-$HOME/.config}/autostart
doc_dir=${XDG_DATA_HOME:-$HOME/.local/share}/doc/rust-router
units=(rust-router-wrouter.service rust-router-arouter.service rust-router-panel.service)

systemctl_user() {
  if command -v systemctl >/dev/null 2>&1 && [ -n "${XDG_RUNTIME_DIR:-}" ]; then
    systemctl --user "$@"
  else
    echo "systemctl --user is unavailable (no XDG_RUNTIME_DIR); skipping: systemctl --user $*" >&2
    return 0
  fi
}

if [ "$do_uninstall" = 1 ]; then
  for unit in "${units[@]}"; do
    systemctl_user disable --now "$unit" >/dev/null 2>&1 || true
    rm -f "$unit_dir/$unit"
  done
  systemctl_user daemon-reload || true
  rm -f "$bindir/wrouter" "$bindir/arouter" "$bindir/panel" "$bindir/rust-router-panel"
  rm -f "$desktop_dir/rust-router.desktop" "$autostart_dir/rust-router-panel.desktop"
  rm -rf "$doc_dir"
  rm -f "$state_dir/install.prefix"
  echo "removed rust-router programs, units and desktop entries"
  echo "kept config: $config_dir"
  echo "kept state:  $state_dir"
  exit 0
fi

case "$release_dir" in
  "") for candidate in "$repo/dist" "$repo/target/release"; do
        if [ -x "$candidate/wrouter" ] && [ -x "$candidate/arouter" ] && [ -x "$candidate/panel" ]; then
          release_dir=$candidate
          break
        fi
      done
      ;;
esac
if [ -z "$release_dir" ]; then
  echo "rust-router binaries not found; run scripts/build.sh first or pass --release-dir DIR" >&2
  exit 2
fi
for exe in wrouter arouter panel; do
  if [ ! -x "$release_dir/$exe" ]; then
    echo "missing executable: $release_dir/$exe" >&2
    exit 2
  fi
done

mkdir -p "$bindir" "$config_dir" "$unit_dir" "$desktop_dir" "$state_dir" "$doc_dir"
printf '%s\n' "$prefix" > "$state_dir/install.prefix"
install -m 0755 "$release_dir/wrouter" "$bindir/wrouter"
install -m 0755 "$release_dir/arouter" "$bindir/arouter"
install -m 0755 "$release_dir/panel" "$bindir/panel"
install -m 0755 "$script_dir/rust-router-panel" "$bindir/rust-router-panel"

for unit in "${units[@]}"; do
  sed -e "s|@BINDIR@|$bindir|g" -e "s|@DOCDIR@|$doc_dir|g" \
    "$script_dir/systemd/$unit" > "$unit_dir/$unit"
  chmod 0644 "$unit_dir/$unit"
done

sed "s|@BINDIR@|$bindir|g" "$script_dir/rust-router.desktop.in" > "$desktop_dir/rust-router.desktop"
chmod 0644 "$desktop_dir/rust-router.desktop"
if [ "$do_autostart" = 1 ]; then
  mkdir -p "$autostart_dir"
  sed "s|@BINDIR@|$bindir|g" "$script_dir/autostart/rust-router-panel.desktop.in" > "$autostart_dir/rust-router-panel.desktop"
  chmod 0644 "$autostart_dir/rust-router-panel.desktop"
fi

# Config templates are installed once. A cutover operator normally copies the
# live Go configs here instead and sets the same tokens in router.env.
if [ ! -e "$config_dir/wrouter.yaml" ]; then
  accounts_dir=${WARP_ACCOUNTS:-$HOME/.local/share/warp-router/accounts}
  sed "s|@ACCOUNTS_DIR@|$accounts_dir|g" "$script_dir/config/wrouter.yaml" > "$config_dir/wrouter.yaml"
  echo "installed $config_dir/wrouter.yaml (edit accounts_dir/pool before use)"
else
  echo "keeping existing $config_dir/wrouter.yaml"
fi
if [ ! -e "$config_dir/arouter.yaml" ]; then
  install -m 0644 "$script_dir/config/arouter.yaml" "$config_dir/arouter.yaml"
  echo "installed $config_dir/arouter.yaml (add providers before use)"
else
  echo "keeping existing $config_dir/arouter.yaml"
fi

if [ ! -e "$config_dir/router.env" ]; then
  umask 077
  random_hex() {
    if [ -r /dev/urandom ]; then
      od -An -N32 -tx1 /dev/urandom | tr -d ' \n'
    elif command -v openssl >/dev/null 2>&1; then
      openssl rand -hex 32
    else
      printf '%s-%s-%s\n' "$(date +%s%N 2>/dev/null || date +%s)" "$$" "$RANDOM" | sha256sum | cut -d' ' -f1
    fi
  }
  pool_token=$(random_hex)
  admin_token=$(random_hex)
  ui_token=$(random_hex)
  if [ -z "$pool_token" ] || [ -z "$admin_token" ] || [ -z "$ui_token" ]; then
    echo "could not generate tokens: no /dev/urandom, openssl or sha256sum" >&2
    exit 2
  fi
  {
    echo "# rust-router secrets. This file is chmod 600; do not commit it."
    echo "WROUTER_TOKEN=$pool_token"
    echo "AROUTER_ADMIN_TOKEN=$admin_token"
    echo "AROUTER_UI_TOKEN=$ui_token"
    echo "RR_UI_URL=http://127.0.0.1:9002"
    echo "RR_POOL_URL=http://127.0.0.1:8787"
  } > "$config_dir/router.env"
  chmod 600 "$config_dir/router.env"
  echo "generated $config_dir/router.env (tokens; mode 600)"
else
  echo "keeping existing $config_dir/router.env"
fi

install -m 0644 "$script_dir/README.md" "$doc_dir/README.md"
systemctl_user daemon-reload || true

echo "installed rust-router into $prefix"
echo "  config: $config_dir"
echo "  state:  $state_dir"
echo "  units:  ${units[*]}"
if [ "$do_enable" = 1 ]; then
  systemctl_user enable --now rust-router-wrouter.service
  systemctl_user enable --now rust-router-arouter.service
  # The panel needs a graphical session; enable it but do not fail the install
  # when this shell is not inside one.
  systemctl_user enable rust-router-panel.service >/dev/null 2>&1 || true
  echo "enabled wrouter + arouter user units"
  echo "check: systemctl --user status rust-router-wrouter rust-router-arouter"
else
  echo "not enabled; run with --enable or:"
  echo "  systemctl --user enable --now rust-router-wrouter.service rust-router-arouter.service"
fi
if [ "$do_autostart" = 1 ]; then
  echo "autostart entry installed for the next graphical login"
fi
