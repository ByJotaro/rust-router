# rust-router on Linux (packaging)

This directory installs the same three binaries produced by
`scripts/build.sh`: `wrouter` (pool/egress daemon), `arouter` (OpenAI gateway)
and `panel` (native egui client). There is no WebView and no Node runtime.

| Path | Purpose |
|---|---|
| `install.sh` | Install binaries, systemd user units, desktop entry and config templates |
| `systemd/rust-router-wrouter.service` | `wrouter` on `127.0.0.1:8787` |
| `systemd/rust-router-arouter.service` | `arouter` on `127.0.0.1:9001`, UI API `9002` |
| `systemd/rust-router-panel.service` | Panel in a graphical user session |
| `config/wrouter.yaml` | Pool template (installed once, never overwritten) |
| `config/arouter.yaml` | Gateway template (installed once, never overwritten) |
| `rust-router-panel` | Launcher that reads tokens from `router.env` |
| `rust-router.desktop.in` | Desktop entry template (`@BINDIR@` substituted) |
| `autostart/rust-router-panel.desktop.in` | XDG autostart template (`--autostart`) |

## Install

Build first, then install for the current user:

```bash
./scripts/build.sh
./packaging/linux/install.sh --enable
```

With no `--release-dir`, the installer uses `dist/` (falling back to
`target/release`). It installs into `~/.local/bin`, writes user units under
`~/.config/systemd/user`, generates `~/.config/rust-router/router.env` with
mode `0600` (only when absent), and installs config templates only when the
target file does not exist. It never overwrites an existing config or token
file.

Flags:

```text
--prefix DIR       install prefix for binaries (default ~/.local)
--release-dir DIR  directory containing wrouter/arouter/panel
--enable           enable and start the wrouter and arouter user units
--autostart        install the XDG autostart entry for the panel
--uninstall        stop/disable and remove programs, units and desktop files
```

`--uninstall` deliberately keeps `~/.config/rust-router` (configs and
credentials) and `~/.local/share/rust-router` (runtime state). It reuses the
prefix recorded at install time; pass `--prefix` if that record is gone.
Delete the kept directories yourself only after a backup.

A user unit enabled with `--enable` starts when the user session starts. To
run the daemons after a reboot without an interactive login, enable lingering
once (this is a privileged operation and is not done by the installer):

```bash
sudo loginctl enable-linger "$USER"
```

Service checks:

```bash
systemctl --user status rust-router-wrouter rust-router-arouter
journalctl --user -u rust-router-arouter -n 100 --no-pager
curl -fsS http://127.0.0.1:8787/healthz
curl -fsS http://127.0.0.1:9001/healthz
```

The panel entry is available in the application menu and, with `--autostart`,
in `~/.config/autostart`. Both start `~/.local/bin/rust-router-panel`, which
sources `~/.config/rust-router/router.env` and maps `AROUTER_UI_TOKEN` /
`WROUTER_TOKEN` to the panel flags. Tokens are never written into a
`.desktop` file.

## Cutover and rollback

For a one-command cutover from the Go daemons, use
`scripts/start-rust-stack.sh` (see `docs/RUNBOOK.md`). It neutralizes and
records the Go systemd user units and guard timers, starts the Rust stack from
copied configs, and `scripts/rollback-go-stack.sh` restores the recorded units
and starts the Go daemons. The systemd units in this directory are the normal
post-cutover service path; the cutover script is for the migration window.

## Privileges and TUN

`wrouter` in the current tree is a proxy/pool daemon. It opens outbound UDP
sockets for WARP lanes and may bind the loopback proxy ports `1080`/`8118`
(both above 1024). It does **not** create a TUN device or change routes, so
the shipped user units run without root and without capabilities.

TUN/VPN dataplane modes (the menu-bar "VPN" mode of the Go application) are
not implemented in the Rust `wrouter` yet; this is recorded in
`docs/DROPPED.md` and `README.md`. Do not grant privileges to the current
binary in anticipation of that mode.

When TUN support lands, the expected privilege model is:

- capability `CAP_NET_ADMIN` for creating/configuring the TUN device and
  routes, plus `CAP_NET_RAW` if raw sockets are used;
- access to `/dev/net/tun`;
- no setuid-root binary and no service-wide `User=root`.

A **systemd user unit cannot acquire host `CAP_NET_ADMIN`**: the user manager
does not have it, so do not add `AmbientCapabilities=` to
`~/.config/systemd/user/rust-router-wrouter.service` and expect it to work.
The privilege-bearing mode, when implemented, belongs in a system-level unit
running as a dedicated account (or in a small helper that passes a TUN fd to
the unprivileged daemon). A sketch, not installed by `install.sh`:

```ini
# /etc/systemd/system/rust-router-wrouter.service.d/tun.conf
[Service]
User=rust-router
AmbientCapabilities=CAP_NET_ADMIN CAP_NET_RAW
CapabilityBoundingSet=CAP_NET_ADMIN CAP_NET_RAW
# Review NoNewPrivileges for the systemd version in use before enabling this.
NoNewPrivileges=false
DevicePolicy=closed
DeviceAllow=/dev/null rw
DeviceAllow=/dev/urandom r
DeviceAllow=/dev/random r
DeviceAllow=/dev/net/tun rw
# A system unit cannot use %h: point config/data/accounts at absolute paths.
```

The shipped user units remain the proxy/pool path and keep
`NoNewPrivileges=true`. A root daemon would also read a different home and
account directory unless every path is set explicitly. Validate a TUN change
on the test block (`18787`, `28000-28099`) before enabling it anywhere.

## Local validation limitation

The packaging was authored on the Windows development host. This environment
cannot run `systemd-analyze verify`, `systemctl --user`, or a Linux build; the
scripts were checked with `bash -n`, and the repository CI
(`.github/workflows/ci.yml`) builds, tests and starts the same binaries under
`xvfb-run` on `ubuntu-latest`. Treat the first Linux run in CI as the
packaging gate.
