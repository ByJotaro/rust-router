#!/usr/bin/env bash
# Linux/CI smoke: start wrouter + arouter + the embedded mock upstream from
# checked-in example configs on loopback ports, verify the pool v1/v2 and
# gateway/UI surfaces, run the panel headless, then stop only the PIDs this
# script started. No live port, live config or live data root is touched.
#
#   scripts/ci-smoke.sh target/debug
#   CI_POOL_PORT=28081 CI_GATEWAY_PORT=28082 ... scripts/ci-smoke.sh dist
#
# Defaults are the documented test block: 18787 (pool), 19001/19002 (gateway,
# UI), 19100 (mock). Override the four CI_* ports when another stand is using
# the defaults. Requires bash, curl and the three binaries in the given dir.
set -euo pipefail

repo=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
bindir=${1:-$repo/target/debug}
logs=${RR_CI_LOGDIR:-$repo/.run/ci-smoke}
pool_port=${CI_POOL_PORT:-18787}
gateway_port=${CI_GATEWAY_PORT:-19001}
ui_port=${CI_UI_PORT:-19002}
mock_port=${CI_MOCK_PORT:-19100}
lane_base=${CI_LANE_BASE:-28000}
case "$(uname -s 2>/dev/null || echo unknown)" in
  MINGW*|MSYS*|CYGWIN*) exe=.exe ;;
  *) exe= ;;
esac
wrouter=$bindir/wrouter$exe
arouter=$bindir/arouter$exe
panel=$bindir/panel$exe
pool_token=test-only-wrouter-token
admin_token=test-only-admin-token
ui_token=test-only-ui-token
pids=()
failed=0

mkdir -p "$logs"
config=$logs/config
rm -rf "$config"
mkdir -p "$config"

cleanup() {
  local pid
  for pid in "${pids[@]:-}"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill "$pid" 2>/dev/null || true
    fi
  done
  wait 2>/dev/null || true
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  failed=1
  exit 1
}

wait_http() {
  local url=$1 token=${2:-} tries=${3:-80}
  local i
  for ((i = 0; i < tries; i++)); do
    if [ -n "$token" ]; then
      if curl -fsS -m 2 -H "Authorization: Bearer $token" "$url" >/dev/null 2>&1; then return 0; fi
    else
      if curl -fsS -m 2 "$url" >/dev/null 2>&1; then return 0; fi
    fi
    sleep 0.25
  done
  return 1
}

check_code() {
  local name=$1 expected=$2 url=$3 token=${4:-} body=${5:-}
  local out=$logs/$name.body code
  if [ -n "$body" ]; then
    code=$(curl -sS -m 20 -o "$out" -w '%{http_code}' -H "Authorization: Bearer $token" \
      -H 'Content-Type: application/json' --data-binary "@$body" "$url")
  elif [ -n "$token" ]; then
    code=$(curl -sS -m 10 -o "$out" -w '%{http_code}' -H "Authorization: Bearer $token" "$url")
  else
    code=$(curl -sS -m 10 -o "$out" -w '%{http_code}' "$url")
  fi
  if [ "$code" != "$expected" ]; then
    fail "$name: HTTP $code (expected $expected); body: $(cat "$out" 2>/dev/null | head -c 400)"
  fi
  echo "PASS $name (HTTP $code)"
}

check_contains() {
  local name=$1 file=$2 needle=$3
  if ! grep -qF -- "$needle" "$file"; then
    fail "$name: missing '$needle' in $file"
  fi
  echo "PASS $name contains '$needle'"
}

for exe_path in "$wrouter" "$arouter" "$panel"; do
  [ -x "$exe_path" ] || fail "missing executable $exe_path"
done
for port in "$pool_port" "$gateway_port" "$ui_port" "$mock_port"; do
  case "$port" in ''|*[!0-9]*) fail "invalid port $port" ;; esac
done

# Copy the checked-in examples and retarget only the loopback test ports.
sed -e "s/18787/$pool_port/g" -e "s/28000/$lane_base/g" -e "s/28050/$lane_base/g" \
  "$repo/examples/wrouter.yaml" > "$config/wrouter.yaml"
sed -e "s/19001/$gateway_port/g" -e "s/19002/$ui_port/g" -e "s/19100/$mock_port/g" \
  "$repo/examples/arouter.yaml" > "$config/arouter.yaml"

"$wrouter" --config "$config/wrouter.yaml" --data-root "$logs/wrouter-data" \
  >"$logs/wrouter.out" 2>"$logs/wrouter.err" &
pids+=("$!")
wait_http "http://127.0.0.1:$pool_port/health" "" 80 || fail "wrouter health; see $logs/wrouter.err"

"$arouter" --config "$config/arouter.yaml" --data-root "$logs/arouter-data" \
  >"$logs/arouter.out" 2>"$logs/arouter.err" &
pids+=("$!")
wait_http "http://127.0.0.1:$gateway_port/healthz" "" 120 || fail "arouter health; see $logs/arouter.err"
wait_http "http://127.0.0.1:$mock_port/healthz" "" 80 || fail "embedded mock health"

check_code pool-health 200 "http://127.0.0.1:$pool_port/api/v1/pool/health" "$pool_token"
check_code pool-v1 200 "http://127.0.0.1:$pool_port/api/v1/pool" "$pool_token"
check_code pool-v2 200 "http://127.0.0.1:$pool_port/api/v2/pool/snapshot" "$pool_token"
check_code gateway-models 200 "http://127.0.0.1:$gateway_port/v1/models" "$admin_token"
check_code ui-snapshot 200 "http://127.0.0.1:$ui_port/api/v1/ui/snapshot" "$ui_token"

chat=$logs/chat.json
printf '%s\n' '{"model":"mock","messages":[{"role":"user","content":"ci smoke"}]}' >"$chat"
check_code gateway-chat 200 "http://127.0.0.1:$gateway_port/v1/chat/completions" "$admin_token" "$chat"
check_contains gateway-chat-reply "$logs/gateway-chat.body" 'MOCK_OK'

stream=$logs/stream.json
printf '%s\n' '{"model":"mock","stream":true,"messages":[{"role":"user","content":"ci smoke stream"}]}' >"$stream"
code=$(curl -sS -m 20 -N -o "$logs/gateway-stream.body" -w '%{http_code}' \
  -H "Authorization: Bearer $admin_token" -H 'Content-Type: application/json' \
  --data-binary "@$stream" "http://127.0.0.1:$gateway_port/v1/chat/completions")
[ "$code" = 200 ] || fail "gateway-stream: HTTP $code"
grep -q 'data:' "$logs/gateway-stream.body" || fail "gateway-stream: no SSE data"
grep -qF '[DONE]' "$logs/gateway-stream.body" || fail "gateway-stream: no [DONE]"
echo "PASS gateway-stream (HTTP 200, SSE data + [DONE])"

"$panel" --mock --headless --frames 3 >"$logs/panel-mock.out" 2>"$logs/panel-mock.err" \
  || fail "panel mock headless; see $logs/panel-mock.err"
check_contains panel-mock "$logs/panel-mock.out" "panel headless ok"

timeout 60 "$panel" --api "http://127.0.0.1:$ui_port" --token "$ui_token" \
  --pool-api "http://127.0.0.1:$pool_port" --pool-token "$pool_token" \
  --headless --frames 3 >"$logs/panel-live.out" 2>"$logs/panel-live.err" \
  || fail "panel live headless; see $logs/panel-live.err"
check_contains panel-live "$logs/panel-live.out" "panel headless ok"

echo "ci smoke: PASS (pool :$pool_port, gateway :$gateway_port, ui :$ui_port, mock :$mock_port)"
