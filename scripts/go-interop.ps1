# Go arouter <-> Rust wrouter interoperability stand.
#
# Starts, on isolated loopback test ports:
#   * the Rust mock upstream (bins/mockup),
#   * the Rust wrouter with `driver: mock` and per-lane HTTP proxies,
#   * the CURRENT Go arouter (pinned binary) with an isolated LOCALAPPDATA,
#     transport.mode=pool and the v1 pool API pointed at the Rust wrouter,
# then exercises the v1/v2 pool contract and one real chat request through
# Go arouter -> Rust pool -> lane proxy -> mock upstream.
#
# Nothing in the repository is modified by a run: configs, state, logs and
# evidence all live under D:/OMP_TMP/go-interop-<stamp>. The live stack ports
# (8787/9001/...) are only read, never bound.
#
# Usage:
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/go-interop.ps1
#   powershell ... -File scripts/go-interop.ps1 -Build -KeepProcesses
#
# Exit code 0 = every interop check passed.

param(
    [int]$Size = 3,
    [string]$DataRoot = "",
    [string]$WrouterExe = "D:/OMP_TMP/rr-target-main/debug/wrouter.exe",
    [string]$MockupExe = "D:/OMP_TMP/rr-target-main/debug/mockup.exe",
    [string]$GoExe = "C:/Users/jotaro/AppData/Local/ai-router/ai-router.exe",
    [string]$GoMd5 = "ab75b80e12ed5fb051f5084633d3906c",
    [int]$HttpTimeout = 20,
    [switch]$Build,
    [switch]$KeepProcesses
)

$ErrorActionPreference = "Stop"
$script:Results = @()
$script:Failures = 0
$script:Owned = @()
$script:Launched = @()
$script:ExitCode = 0

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
$stamp = Get-Date -Format "yyyyMMdd-HHmmss"
if (-not $DataRoot) { $DataRoot = Join-Path "D:/OMP_TMP" "go-interop-$stamp" }
$DataRoot = [IO.Path]::GetFullPath($DataRoot)
$Logs = Join-Path $DataRoot "logs"
$ConfigDir = Join-Path $DataRoot "config"
$LocalAppData = Join-Path $DataRoot "localappdata"
$WrouterData = Join-Path $DataRoot "wrouter-data"
New-Item -ItemType Directory -Force -Path $Logs, $ConfigDir, $LocalAppData, $WrouterData | Out-Null

# The live stack that must stay untouched, plus other agents' reserved stands.
$LivePorts = @(8787, 9001, 9002, 1080, 8118, 19100) + (8750..8769) + (8250..8269)
$ForeignStandPorts = @(18887, 18901, 18902, 19001, 19002, 19003)

function Test-PortFree([int]$Port) {
    $listener = $null
    try {
        $listener = New-Object System.Net.Sockets.TcpListener([System.Net.IPAddress]::Loopback, $Port)
        $listener.Server.ExclusiveAddressUse = $true
        $listener.Start()
        return $true
    } catch {
        return $false
    } finally {
        if ($listener) { try { $listener.Stop() } catch { } }
    }
}

function Write-Utf8NoBom([string]$Path, [string]$Text) {
    [IO.File]::WriteAllText($Path, $Text, (New-Object System.Text.UTF8Encoding($false)))
}

function Add-Check {
    param(
        [string]$Case,
        [string]$Request,
        [string]$Expected,
        $Status,
        $Body,
        [bool]$Pass,
        [string]$Detail = ""
    )
    $script:Results += [pscustomobject]@{
        case    = $Case
        request = $Request
        expected= $Expected
        status  = $Status
        pass    = $Pass
        detail  = $Detail
        body    = [string]$Body
    }
    if (-not $Pass) { $script:Failures++ }
}

function Invoke-Curl {
    param(
        [string]$Name,
        [string]$Method,
        [string]$Url,
        [AllowNull()][string]$Body = $null,
        [string[]]$Headers = @()
    )
    $bodyFile = Join-Path $Logs "$Name.body"
    $curlArgs = @("-s", "-m", "$HttpTimeout", "-o", $bodyFile, "-w", "%{http_code}", "-X", $Method)
    foreach ($header in $Headers) { $curlArgs += @("-H", $header) }
    if ($PSBoundParameters.ContainsKey("Body") -and $null -ne $Body) {
        # Windows PowerShell 5.1 mangles embedded quotes when a JSON body is
        # passed as a native command-line argument; hand curl a file instead.
        $requestFile = Join-Path $Logs "$Name.request.json"
        Write-Utf8NoBom $requestFile $Body
        $curlArgs += @("-H", "Content-Type: application/json", "--data-binary", "@$requestFile")
    }
    $curlArgs += $Url
    $statusText = & curl.exe @curlArgs 2>$null
    $code = -1
    if ("$statusText" -match '^(\d{3})$') { $code = [int]$Matches[1] }
    $text = ""
    if (Test-Path $bodyFile) { $text = [IO.File]::ReadAllText($bodyFile) }
    $record = [pscustomobject]@{
        case         = $Name
        method       = $Method
        url          = $Url
        request_body = $Body
        status       = $code
        body         = $text
    }
    $record | ConvertTo-Json -Depth 6 | Set-Content -Encoding UTF8 (Join-Path $Logs "$Name.evidence.json")
    return $record
}

function Test-StatusBody {
    param(
        [string]$Case,
        [string]$Request,
        [string]$Expected,
        $Result,
        [int]$ExpectedStatus,
        [string[]]$Contains = @()
    )
    $ok = ($Result.status -eq $ExpectedStatus)
    $missing = @()
    foreach ($needle in $Contains) {
        if (-not $Result.body.Contains($needle)) { $missing += $needle }
    }
    if ($missing.Count -gt 0) { $ok = $false }
    $detail = ""
    if ($Result.status -ne $ExpectedStatus) { $detail = "status=$($Result.status) expected $ExpectedStatus" }
    if ($missing.Count -gt 0) { $detail += " missing=$($missing -join ',')" }
    Add-Check -Case $Case -Request $Request -Expected $Expected -Status $Result.status -Body $Result.body -Pass $ok -Detail $detail
    return $ok
}

function Wait-Http {
    param([string]$Url, [int]$Seconds = 30, [string[]]$Headers = @(), [int]$Want = 200)
    $deadline = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $deadline) {
        $curlArgs = @("-s", "-m", "2", "-o", "NUL", "-w", "%{http_code}")
        foreach ($header in $Headers) { $curlArgs += @("-H", $header) }
        $curlArgs += $Url
        $code = & curl.exe @curlArgs 2>$null
        if ("$code" -eq "$Want") { return $true }
        Start-Sleep -Milliseconds 300
    }
    return $false
}

function Start-Logged {
    param([string]$Name, [string]$File, [string[]]$Arguments, [hashtable]$Environment = @{})
    $outLog = Join-Path $Logs "$Name.log"
    $errLog = Join-Path $Logs "$Name.err.log"
    $saved = @{}
    foreach ($key in $Environment.Keys) {
        $saved[$key] = [Environment]::GetEnvironmentVariable($key, "Process")
        [Environment]::SetEnvironmentVariable($key, [string]$Environment[$key], "Process")
    }
    try {
        $startArgs = @{
            FilePath               = $File
            WindowStyle            = "Hidden"
            PassThru               = $true
            RedirectStandardOutput = $outLog
            RedirectStandardError  = $errLog
        }
        if ($Arguments.Count -gt 0) { $startArgs.ArgumentList = $Arguments }
        $process = Start-Process @startArgs
    } finally {
        foreach ($key in $saved.Keys) {
            [Environment]::SetEnvironmentVariable($key, $saved[$key], "Process")
        }
    }
    $script:Owned += [pscustomobject]@{ name = $Name; pid = $process.Id; path = $File }
    $script:Launched += [pscustomobject]@{ name = $Name; pid = $process.Id; path = $File }
    return $process
}

function Stop-Owned {
    $records = @($script:Owned)
    [array]::Reverse($records)
    foreach ($record in $records) {
        $process = Get-Process -Id $record.pid -ErrorAction SilentlyContinue
        if (-not $process) { continue }
        $actual = ""
        try { $actual = [IO.Path]::GetFullPath($process.Path) } catch { }
        $expected = [IO.Path]::GetFullPath($record.path)
        if ($actual -ieq $expected) {
            Stop-Process -Id $record.pid -Force -ErrorAction SilentlyContinue
        }
    }
    $script:Owned = @()
}

function Get-ProxyChatCount {
    if (-not (Test-Path $ProxyLog)) { return 0 }
    $count = 0
    foreach ($line in Get-Content $ProxyLog) {
        try {
            $row = $line | ConvertFrom-Json
            if ($row.provider_path -eq "/v1/chat/completions" -and $row.status -eq 200) { $count++ }
        } catch { }
    }
    return $count
}

function Get-LiveSnapshot {
    # Get-NetTCPConnection on this host is slow and intermittently returns an
    # empty set for a listener that is up. psutil reads the same Windows TCP
    # table quickly and deterministically (listening rows surface as NONE).
    $rows = @()
    $livePy = Join-Path $DataRoot "live_snapshot.py"
    if (-not (Test-Path $livePy)) {
        $liveSource = @'
import json
import psutil
rows = []
seen = set()
for conn in psutil.net_connections(kind="tcp"):
    if conn.laddr and conn.laddr.port in (8787, 9001) and conn.status in ("LISTEN", "NONE"):
        key = (conn.laddr.port, conn.pid)
        if key in seen:
            continue
        seen.add(key)
        rows.append({"port": conn.laddr.port, "pid": conn.pid})
print(json.dumps(rows))
'@
        Write-Utf8NoBom $livePy $liveSource
    }
    $raw = ""
    for ($attempt = 0; $attempt -lt 3; $attempt++) {
        $raw = & python $livePy 2>$null
        if ($LASTEXITCODE -eq 0 -and "$raw".Trim().StartsWith("[")) {
            $candidateRows = @()
            try { $candidateRows = @($raw | ConvertFrom-Json) } catch { $candidateRows = @() }
            if ($candidateRows.Count -gt 0) { $rows = $candidateRows; break }
        }
        Start-Sleep -Milliseconds 400
    }
    if ($rows.Count -eq 0) {
        foreach ($port in @(8787, 9001)) {
            $connections = @()
            for ($attempt = 0; $attempt -lt 3 -and $connections.Count -eq 0; $attempt++) {
                $connections = @(Get-NetTCPConnection -State Listen -LocalPort $port -ErrorAction SilentlyContinue)
                if ($connections.Count -eq 0) { Start-Sleep -Milliseconds 500 }
            }
            foreach ($connection in $connections) {
                $rows += [pscustomobject]@{ port = $port; pid = $connection.OwningProcess }
            }
        }
    }
    $out = @()
    foreach ($row in ($rows | Sort-Object port, pid -Unique)) {
        $owner = Get-Process -Id ([int]$row.pid) -ErrorAction SilentlyContinue
        $out += [pscustomobject]@{
            port    = [int]$row.port
            pid     = [int]$row.pid
            process = if ($owner) { $owner.ProcessName } else { $null }
            path    = if ($owner) { $owner.Path } else { $null }
        }
    }
    if (@($out | Where-Object { $_.port -eq 8787 }).Count -eq 0) {
        $out += [pscustomobject]@{ port = 8787; pid = $null; process = $null; path = $null }
    }
    if (@($out | Where-Object { $_.port -eq 9001 }).Count -eq 0) {
        $out += [pscustomobject]@{ port = 9001; pid = $null; process = $null; path = $null }
    }
    return $out
}

function Write-GoConfig([string]$Path, [string]$PoolApi) {
    $text = @"
autostart: false
server:
  host: 127.0.0.1
  port: $GoPort
  log_level: info
admin_token: interop-admin-token
provider_defaults:
  retry:
    attempts: 1
    backoff_ms: 10
providers:
  mock:
    type: openai-compatible
    base_url: http://127.0.0.1:$MockPort/v1
    api_keys: [interop-dummy-key]
    models: [mock-model]
    transport:
      mode: pool
      api_url: http://127.0.0.1:$WrouterPort
      token: interop-pool-token
      pool_api: $PoolApi
      fanout: 1
      rounds: 1
      cooldown_s: 5
      per_request: true
      direct_fallback: false
      allow_home_ip_direct: false
      wait_for_lease_s: 10
hub:
  register: false
  addr: 127.0.0.1:$HubPort
modules:
  egress: {auto: false}
  hub: {auto: false}
  warp: {auto: false}
"@
    Write-Utf8NoBom $Path $text
}

# ---------------------------------------------------------------- preflight

$goHash = (Get-FileHash -Algorithm MD5 -Path $GoExe).Hash.ToLower()
if ($goHash -ne $GoMd5.ToLower()) {
    throw "Go arouter binary hash $goHash does not match the pinned current live build $GoMd5. Re-check the pin before running this gate."
}
if ($Build) {
    $env:CARGO_TARGET_DIR = "D:/OMP_TMP/rr-target-main"
    $cargo = if (Test-Path "D:/Rust/cargo/bin/cargo.exe") { "D:/Rust/cargo/bin/cargo.exe" } else { "cargo" }
    if (Test-Path "D:/Rust/rustup") { $env:RUSTUP_HOME = "D:/Rust/rustup" }
    if (Test-Path "D:/Rust/cargo") { $env:CARGO_HOME = "D:/Rust/cargo" }
    Push-Location $RepoRoot
    try {
        & $cargo build -p wrouter -p mockup
        if ($LASTEXITCODE -ne 0) { throw "cargo build -p wrouter -p mockup failed with exit $LASTEXITCODE" }
    } finally {
        Pop-Location
    }
}

foreach ($exe in @($WrouterExe, $MockupExe, $GoExe)) {
    if (-not (Test-Path $exe)) { throw "binary not found: $exe" }
}

$liveBefore = Get-LiveSnapshot
$liveBefore | ConvertTo-Json -Depth 6 | Set-Content -Encoding UTF8 (Join-Path $Logs "live-ports-before.json")

$candidates = @(
    [pscustomobject]@{ name = "A"; go = 19011; wrouter = 19012; mock = 19013; proxyBase = 19014; hub = 19017 },
    [pscustomobject]@{ name = "B"; go = 19014; wrouter = 19015; mock = 19016; proxyBase = 19017; hub = 19020 },
    [pscustomobject]@{ name = "C"; go = 19024; wrouter = 19025; mock = 19026; proxyBase = 19027; hub = 19030 }
)
$chosen = $null
$busyReport = @()
foreach ($candidate in $candidates) {
    $needed = @($candidate.go, $candidate.wrouter, $candidate.mock, $candidate.hub)
    $needed += ($candidate.proxyBase..($candidate.proxyBase + $Size - 1))
    $blocked = $needed | Where-Object { $LivePorts -contains $_ }
    if ($blocked) { throw "candidate $($candidate.name) uses live/reserved port(s): $($blocked -join ',')" }
    $foreign = $needed | Where-Object { $ForeignStandPorts -contains $_ }
    if ($foreign) { throw "candidate $($candidate.name) uses another stand's port(s): $($foreign -join ',')" }
    $busy = @($needed | Where-Object { -not (Test-PortFree $_) })
    if ($busy.Count -eq 0) { $chosen = $candidate; break }
    $busyReport += "candidate $($candidate.name): busy $($busy -join ',')"
}
if (-not $chosen) { throw "no free interop port set; $($busyReport -join '; ')" }

$GoPort = $chosen.go
$WrouterPort = $chosen.wrouter
$MockPort = $chosen.mock
$ProxyBase = $chosen.proxyBase
$HubPort = $chosen.hub
$SocksBase = $ProxyBase + 60
$portsInfo = [pscustomobject]@{
    set        = $chosen.name
    go         = $GoPort
    wrouter    = $WrouterPort
    mock       = $MockPort
    laneProxies= ($ProxyBase..($ProxyBase + $Size - 1))
    hub        = $HubPort
    size       = $Size
    dataRoot   = $DataRoot
}
$portsInfo | ConvertTo-Json -Depth 6 | Set-Content -Encoding UTF8 (Join-Path $Logs "chosen-ports.json")
Write-Host "interop ports: go=$GoPort wrouter=$WrouterPort mock=$MockPort lanes=$ProxyBase..$($ProxyBase + $Size - 1) hub=$HubPort"

# ---------------------------------------------------------------- scripts/config

$ProxyLog = Join-Path $Logs "lane-proxy.jsonl"
$proxyPy = Join-Path $DataRoot "lane_proxy.py"
$proxySource = @'
import http.client, http.server, json, socket, socketserver, sys, threading, time, urllib.parse

LOG_PATH = sys.argv[1]
PORTS = [int(p) for p in sys.argv[2:]]
log_lock = threading.Lock()

def log(entry):
    entry["ts"] = time.strftime("%Y-%m-%dT%H:%M:%S", time.localtime())
    with log_lock:
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(json.dumps(entry, ensure_ascii=False) + "\n")

class Handler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *args):
        pass

    def do_CONNECT(self):
        host, _, port = self.path.partition(":")
        port = int(port or 443)
        try:
            upstream = socket.create_connection((host, port), timeout=15)
        except OSError as exc:
            self.send_error(502, str(exc)); return
        self.send_response(200, "Connection Established")
        self.end_headers()
        log({"port": self.server.server_address[1], "method": "CONNECT", "target": self.path, "status": 200})
        self.close_connection = True
        try:
            while True:
                chunk = self.connection.recv(65536)
                if not chunk: break
                upstream.sendall(chunk)
                resp = upstream.recv(65536)
                if not resp: break
                self.connection.sendall(resp)
        except OSError:
            pass
        finally:
            upstream.close()
        return

    def _proxy(self):
        target = self.path
        parts = urllib.parse.urlsplit(target)
        if not parts.scheme:
            host = self.headers.get("Host", "127.0.0.1")
            parts = urllib.parse.urlsplit("http://" + host + target)
        host = parts.hostname or "127.0.0.1"
        port = parts.port or 80
        path = parts.path or "/"
        if parts.query:
            path += "?" + parts.query
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        headers = {}
        for k, v in self.headers.items():
            lk = k.lower()
            if lk in ("proxy-connection", "proxy-authorization", "connection", "host", "content-length"):
                continue
            headers[k] = v
        headers["Host"] = parts.netloc
        headers["Connection"] = "close"
        try:
            conn = http.client.HTTPConnection(host, port, timeout=30)
            conn.request(self.command, path, body=body, headers=headers)
            resp = conn.getresponse()
            data = resp.read()
            status = resp.status
            reason = resp.reason
            rheaders = resp.getheaders()
            conn.close()
        except Exception as exc:
            self.send_error(502, str(exc))
            log({"port": self.server.server_address[1], "method": self.command, "target": target, "status": 502, "error": str(exc)})
            return
        self.send_response(status, reason)
        for k, v in rheaders:
            if k.lower() in ("transfer-encoding", "connection", "content-length", "keep-alive"):
                continue
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)
        self.close_connection = True
        log({"port": self.server.server_address[1], "method": self.command, "target": target,
             "status": status, "req_bytes": len(body), "resp_bytes": len(data),
             "provider_path": path})

    do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = _proxy

class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True

servers = []
for port in PORTS:
    srv = Server(("127.0.0.1", port), Handler)
    servers.append(srv)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
log({"event": "proxy_start", "ports": PORTS})
print(json.dumps({"ok": True, "ports": PORTS}), flush=True)
for srv in servers:
    srv.serve_forever()
'@
Write-Utf8NoBom $proxyPy $proxySource

$wrouterConfig = Join-Path $ConfigDir "wrouter.yaml"
$wrouterYaml = @"
api:
  host: 127.0.0.1
  port: $WrouterPort
  auth_token: interop-pool-token
  allow_lan: false

driver: mock

pool:
  enabled: true
  size: $Size
  base_socks: $SocksBase
  base_http: $ProxyBase
  health_interval_ms: 30000
  rotate_stagger_ms: 0

proxy:
  enabled: false
"@
Write-Utf8NoBom $wrouterConfig $wrouterYaml

$goConfigV1 = Join-Path $ConfigDir "arouter-v1.yaml"
$goConfigV2 = Join-Path $ConfigDir "arouter-v2.yaml"
Write-GoConfig $goConfigV1 "v1"
Write-GoConfig $goConfigV2 "v2"

# ---------------------------------------------------------------- launch

try {
    Write-Host "starting mock upstream on $MockPort"
    $mock = Start-Logged -Name "mockup" -File $MockupExe -Arguments @() `
        -Environment @{ MOCKUP_ADDR = "127.0.0.1:$MockPort" }
    if (-not (Wait-Http "http://127.0.0.1:$MockPort/health" 20)) {
        throw "mock upstream did not become ready; see $Logs/mockup.err.log"
    }

    Write-Host "starting Rust wrouter on $WrouterPort"
    $wrouter = Start-Logged -Name "wrouter" -File $WrouterExe `
        -Arguments @("--config", $wrouterConfig, "--data-root", $WrouterData)
    if (-not (Wait-Http "http://127.0.0.1:$WrouterPort/health" 20)) {
        throw "wrouter did not become ready; see $Logs/wrouter.err.log"
    }

    Write-Host "starting lane proxies $ProxyBase..$($ProxyBase + $Size - 1)"
    $python = (Get-Command python).Source
    $proxyArgs = @($proxyPy, $ProxyLog) + @($ProxyBase..($ProxyBase + $Size - 1) | ForEach-Object { "$_" })
    $proxy = Start-Logged -Name "lane-proxy" -File $python -Arguments $proxyArgs
    foreach ($port in $ProxyBase..($ProxyBase + $Size - 1)) {
        $ok = $false
        $deadline = (Get-Date).AddSeconds(15)
        while ((Get-Date) -lt $deadline) {
            $code = & curl.exe -s -m 2 -o NUL -w "%{http_code}" -x "http://127.0.0.1:$port" "http://127.0.0.1:$MockPort/health" 2>$null
            if ("$code" -eq "200") { $ok = $true; break }
            Start-Sleep -Milliseconds 250
        }
        if (-not $ok) { throw "lane proxy on $port did not become ready; see $Logs/lane-proxy.err.log" }
    }

    $poolHealthHeaders = @("Authorization: Bearer interop-pool-token")
    $adminHeaders = @("Authorization: Bearer interop-admin-token")

    # ------------------------------------------------------------ v1 contract

    $r = Invoke-Curl -Name "v1_mock_health" -Method "GET" -Url "http://127.0.0.1:$MockPort/health"
    Test-StatusBody -Case "mock upstream /health" -Request "GET mock /health" -Expected "200 + mockup" -Result $r -ExpectedStatus 200 -Contains @('"mockup"') | Out-Null

    $r = Invoke-Curl -Name "v1_wrouter_health" -Method "GET" -Url "http://127.0.0.1:$WrouterPort/health"
    Test-StatusBody -Case "wrouter /health" -Request "GET wrouter /health" -Expected "200" -Result $r -ExpectedStatus 200 | Out-Null

    $r = Invoke-Curl -Name "v1_pool_health" -Method "GET" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool/health" -Headers $poolHealthHeaders
    Test-StatusBody -Case "v1 pool health" -Request "GET /api/v1/pool/health" -Expected "200 healthy, up=$Size" -Result $r -ExpectedStatus 200 -Contains @('"healthy":true', "`"up`":$Size") | Out-Null

    $r = Invoke-Curl -Name "v1_pool_status" -Method "GET" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool" -Headers $poolHealthHeaders
    Test-StatusBody -Case "v1 pool status" -Request "GET /api/v1/pool" -Expected "200 size=$Size, backends up with http_addr/public_ip" -Result $r -ExpectedStatus 200 -Contains @("`"size`":$Size", '"state":"up"', '"http_addr":', '"public_ip":') | Out-Null

    # Go's Wails panel decodes this exact shape into gui.WarpPoolStats.
    $r = Invoke-Curl -Name "v1_pool_stats" -Method "GET" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool/stats" -Headers $poolHealthHeaders
    Test-StatusBody -Case "v1 pool stats (Go GUI shape)" -Request "GET /api/v1/pool/stats" -Expected "200 Go WarpPoolStats fields" -Result $r -ExpectedStatus 200 -Contains @('"enabled":true', '"state":"ready"', "`"size`":$Size", "`"up`":$Size", '"starting":', '"down":', '"unique_egresses":', '"anycast_egresses":', '"acquire_total":', '"acquire_ok":', '"acquire_fail":', '"release_total":', '"rotate_total":', '"restarts":', '"backends":[') | Out-Null

    $acquires = @()
    foreach ($index in 1..$Size) {
        $r = Invoke-Curl -Name "v1_acquire_$index" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool/acquire" -Headers $poolHealthHeaders
        Test-StatusBody -Case "v1 acquire #$index" -Request "POST /api/v1/pool/acquire" -Expected "200 lease_id + proxy_url" -Result $r -ExpectedStatus 200 -Contains @('"lease_id"', '"proxy_url":"http://127.0.0.1:', '"public_ip"') | Out-Null
        try { $acquires += ($r.body | ConvertFrom-Json) } catch { }
    }
    $distinctProxies = @($acquires | ForEach-Object { $_.proxy_url } | Sort-Object -Unique)
    $distinctIps = @($acquires | ForEach-Object { $_.public_ip } | Sort-Object -Unique)
    Add-Check -Case "v1 acquire diversity" -Request "3 x acquire" -Expected "distinct proxy_url and public_ip per lease" `
        -Status ($acquires.Count) -Body ($acquires | ConvertTo-Json -Depth 6 -Compress) `
        -Pass ($distinctProxies.Count -eq $Size -and $distinctIps.Count -eq $Size) `
        -Detail "proxies=$($distinctProxies -join ',') ips=$($distinctIps -join ',')"

    $known = $acquires[0].lease_id
    $r = Invoke-Curl -Name "v1_release_known" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool/release" -Headers $poolHealthHeaders -Body ('{"lease_id":"' + $known + '"}')
    Test-StatusBody -Case "v1 release known lease" -Request "POST /api/v1/pool/release [$known]" -Expected '200 {"released":true}' -Result $r -ExpectedStatus 200 -Contains @('"released":true') | Out-Null

    $r = Invoke-Curl -Name "v1_release_unknown" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool/release" -Headers $poolHealthHeaders -Body '{"lease_id":"lane-does-not-exist"}'
    Test-StatusBody -Case "v1 release unknown lease" -Request "POST /api/v1/pool/release [unknown]" -Expected "409 unknown lease" -Result $r -ExpectedStatus 409 -Contains @("unknown lease: lane-does-not-exist") | Out-Null

    $beforeRedraw = $acquires | Where-Object { $_.lease_id -eq $known }
    # Go's CLI transport sends the lane's proxied PORT, not a slot number:
    # json.Marshal(map[string]int{"port": port}) in transport_cli.go:3987.
    $redrawPort = ([uri]$beforeRedraw.proxy_url).Port
    $r = Invoke-Curl -Name "v1_redraw_port" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool/redraw" -Headers $poolHealthHeaders -Body ("{`"port`":$redrawPort}")
    Test-StatusBody -Case "v1 redraw (Go port selector)" -Request "POST /api/v1/pool/redraw {port:$redrawPort}" -Expected "200 redrawn one lane, new address" -Result $r -ExpectedStatus 200 -Contains @('"redrawn":true', ('"id":"' + $known + '"')) | Out-Null
    $redraw = $null
    try { $redraw = $r.body | ConvertFrom-Json } catch { }
    $statusAfter = Invoke-Curl -Name "v1_pool_after_redraw" -Method "GET" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool" -Headers $poolHealthHeaders
    $afterPool = $null
    try { $afterPool = $statusAfter.body | ConvertFrom-Json } catch { }
    $sizeKept = $afterPool -and ($afterPool.size -eq $Size) -and ($afterPool.backends.Count -eq $Size)
    $addressChanged = $redraw -and $beforeRedraw -and ($redraw.public_ip -ne $beforeRedraw.public_ip)
    Add-Check -Case "v1 redraw invariants" -Request "redraw {port:$redrawPort} then GET /api/v1/pool" -Expected "size unchanged, one address changed" `
        -Status $statusAfter.status -Body $statusAfter.body `
        -Pass ([bool]($sizeKept -and $addressChanged)) `
        -Detail "old=$($beforeRedraw.public_ip) new=$($redraw.public_ip) size=$($afterPool.size)"

    $r = Invoke-Curl -Name "v1_redraw_unknown" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool/redraw" -Headers $poolHealthHeaders -Body '{"port":65530}'
    Test-StatusBody -Case "v1 redraw unknown port" -Request "POST /api/v1/pool/redraw {port:65530}" -Expected "409 slot not found" -Result $r -ExpectedStatus 409 -Contains @("slot not found") | Out-Null

    $r = Invoke-Curl -Name "v1_pool_disable" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool" -Headers $poolHealthHeaders -Body '{"enabled":false}'
    Test-StatusBody -Case "v1 pool disable" -Request "POST /api/v1/pool {enabled:false}" -Expected '200 "enabled":false' -Result $r -ExpectedStatus 200 -Contains @('"enabled":false') | Out-Null

    $r = Invoke-Curl -Name "v1_acquire_disabled" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool/acquire" -Headers $poolHealthHeaders
    Test-StatusBody -Case "v1 acquire while disabled" -Request "POST /api/v1/pool/acquire [disabled]" -Expected "409 pool not enabled" -Result $r -ExpectedStatus 409 -Contains @("pool not enabled") | Out-Null

    $r = Invoke-Curl -Name "v1_pool_enable" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool" -Headers $poolHealthHeaders -Body '{"enabled":true}'
    Test-StatusBody -Case "v1 pool enable" -Request "POST /api/v1/pool {enabled:true}" -Expected "200 enabled" -Result $r -ExpectedStatus 200 -Contains @('"enabled":true') | Out-Null
    $upAgain = $false
    $deadline = (Get-Date).AddSeconds(20)
    while ((Get-Date) -lt $deadline) {
        $h = Invoke-Curl -Name "v1_pool_health_reenable" -Method "GET" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool/health" -Headers $poolHealthHeaders
        try {
            $hj = $h.body | ConvertFrom-Json
            if ($hj.up -eq $Size) { $upAgain = $true; break }
        } catch { }
        Start-Sleep -Milliseconds 300
    }
    Add-Check -Case "v1 pool re-enable readiness" -Request "GET /api/v1/pool/health after enable" -Expected "up=$Size" -Status 200 -Body $h.body -Pass $upAgain -Detail ""

    $r = Invoke-Curl -Name "v1_pool_busy" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool" -Headers $poolHealthHeaders -Body '{"enabled":true}'
    Test-StatusBody -Case "v1 busy error" -Request "POST /api/v1/pool {enabled:true} [already enabled]" -Expected '409 "pool already enabled"' -Result $r -ExpectedStatus 409 -Contains @("pool already enabled") | Out-Null

    # The Go transport's heal path always calls the v1 rotate endpoint, even
    # when the lease dialect is v2 (transport_pool.go:3014).
    $r = Invoke-Curl -Name "v1_rotate" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v1/pool/rotate?n=1" -Headers $poolHealthHeaders
    Test-StatusBody -Case "v1 rotate (Go heal path)" -Request "POST /api/v1/pool/rotate?n=1" -Expected "200 respawned=1" -Result $r -ExpectedStatus 200 -Contains @('"rotated":1', '"respawned":1') | Out-Null

    # ------------------------------------------------------------ v2 contract

    $r = Invoke-Curl -Name "v2_snapshot" -Method "GET" -Url "http://127.0.0.1:$WrouterPort/api/v2/pool/snapshot" -Headers $poolHealthHeaders
    Test-StatusBody -Case "v2 snapshot" -Request "GET /api/v2/pool/snapshot" -Expected "200 epoch + lanes" -Result $r -ExpectedStatus 200 -Contains @('"epoch"', '"lanes"', '"state":"up"') | Out-Null

    $r = Invoke-Curl -Name "v2_acquire" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v2/pool/acquire" -Headers $poolHealthHeaders -Body ('{"n":2,"ttl_s":60}')
    Test-StatusBody -Case "v2 acquire batch" -Request "POST /api/v2/pool/acquire {n:2,ttl_s:60}" -Expected "200 leases[] with lease_id/proxy_url/epoch" -Result $r -ExpectedStatus 200 -Contains @('"leases"', '"lease_id"', '"proxy_url"', '"epoch"') | Out-Null
    $v2Leases = @()
    try { $v2Leases = @(($r.body | ConvertFrom-Json).leases) } catch { }
    $leaseIds = @($v2Leases | ForEach-Object { $_.lease_id })
    Add-Check -Case "v2 acquire batch size" -Request "v2 acquire n=2" -Expected "2 distinct leases" -Status $r.status -Body $r.body `
        -Pass ($v2Leases.Count -eq 2 -and (@($leaseIds | Sort-Object -Unique).Count) -eq 2) -Detail "ids=$($leaseIds -join ',')"

    $idsJson = ConvertTo-Json -InputObject @($leaseIds) -Compress
    $r = Invoke-Curl -Name "v2_heartbeat" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v2/pool/heartbeat" -Headers $poolHealthHeaders -Body ('{"lease_ids":' + $idsJson + ',"ttl_s":120}')
    Test-StatusBody -Case "v2 heartbeat" -Request "POST /api/v2/pool/heartbeat" -Expected "200 extended both leases" -Result $r -ExpectedStatus 200 -Contains @('"extended"', '"unknown":[]') | Out-Null

    $r = Invoke-Curl -Name "v2_leases" -Method "GET" -Url "http://127.0.0.1:$WrouterPort/api/v2/pool/leases" -Headers $poolHealthHeaders
    Test-StatusBody -Case "v2 leases list" -Request "GET /api/v2/pool/leases" -Expected "200 leases[]" -Result $r -ExpectedStatus 200 -Contains @('"leases"', '"epoch"') | Out-Null

    $r = Invoke-Curl -Name "v2_release" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v2/pool/release" -Headers $poolHealthHeaders -Body ('{"lease_ids":' + $idsJson + '}')
    Test-StatusBody -Case "v2 release" -Request "POST /api/v2/pool/release" -Expected "200 released both leases" -Result $r -ExpectedStatus 200 -Contains @('"released"', '"unknown":[]') | Out-Null

    $r = Invoke-Curl -Name "v2_rotate" -Method "POST" -Url "http://127.0.0.1:$WrouterPort/api/v2/pool/rotate" -Headers $poolHealthHeaders -Body '{"keep_leases":false}'
    Test-StatusBody -Case "v2 rotate" -Request "POST /api/v2/pool/rotate" -Expected "200 rotated>=1 + epoch" -Result $r -ExpectedStatus 200 -Contains @('"rotated"', '"epoch"') | Out-Null

    # ------------------------------------------------------------ Go v1 path

    $phaseV1Db = Join-Path $DataRoot "session-v1.db"
    Write-Host "starting Go arouter (v1 pool client) on $GoPort"
    $goV1 = Start-Logged -Name "arouter-v1" -File $GoExe `
        -Arguments @("serve", "--cli", "--no-autostart", "--config", $goConfigV1) `
        -Environment @{
            LOCALAPPDATA = $LocalAppData
            STORAGE_ENCRYPTION_KEY = "none"
            AI_ROUTER_SESSION_DB = $phaseV1Db
        }
    if (-not (Wait-Http "http://127.0.0.1:$GoPort/v1/models" 30 $adminHeaders)) {
        throw "Go arouter v1 did not become ready; see $Logs/arouter-v1.err.log"
    }

    $r = Invoke-Curl -Name "go_v1_models" -Method "GET" -Url "http://127.0.0.1:$GoPort/v1/models" -Headers $adminHeaders
    Test-StatusBody -Case "Go /v1/models" -Request "GET go /v1/models" -Expected "200 includes mock-model" -Result $r -ExpectedStatus 200 -Contains @('"mock-model"') | Out-Null

    $chatBody = '{"model":"mock-model","messages":[{"role":"user","content":"ping interop v1"}]}'
    $chatCountBefore = Get-ProxyChatCount
    $r = Invoke-Curl -Name "go_v1_chat" -Method "POST" -Url "http://127.0.0.1:$GoPort/v1/chat/completions" -Headers $adminHeaders -Body $chatBody
    Test-StatusBody -Case "Go chat via Rust pool (v1)" -Request "POST go /v1/chat/completions -> rust pool v1 -> mock" -Expected '200 "mock ok"' -Result $r -ExpectedStatus 200 -Contains @('"content":"mock ok"') | Out-Null
    $chatCountAfter = Get-ProxyChatCount
    $proxyChatOk = ($chatCountAfter -gt $chatCountBefore)
    Add-Check -Case "request path proof (v1)" -Request "lane proxy log after v1 chat" -Expected "POST /v1/chat/completions status=200 via lane proxy" -Status $r.status -Body "" -Pass $proxyChatOk -Detail "chat_rows=$chatCountBefore->$chatCountAfter log=$ProxyLog"
    $v1ApiLogged = [bool](Select-String -Path (Join-Path $Logs "arouter-v1.err.log") -Pattern 'pool: api=v1' -Quiet)
    Add-Check -Case "Go selected pool API v1" -Request "arouter-v1.err.log" -Expected "pool: api=v1" -Status "" -Body "" -Pass $v1ApiLogged -Detail ""

    # Restart Go on the same port with the v2 pool client.
    $goProcess = Get-Process -Id $goV1.Id -ErrorAction SilentlyContinue
    if ($goProcess) { Stop-Process -Id $goV1.Id -Force -ErrorAction SilentlyContinue }
    $script:Owned = @($script:Owned | Where-Object { $_.pid -ne $goV1.Id })
    $freed = $false
    $deadline = (Get-Date).AddSeconds(20)
    while ((Get-Date) -lt $deadline) {
        if (Test-PortFree $GoPort) { $freed = $true; break }
        Start-Sleep -Milliseconds 250
    }
    if (-not $freed) { throw "Go port $GoPort did not become free after stopping the v1 client" }

    $phaseV2Db = Join-Path $DataRoot "session-v2.db"
    Write-Host "starting Go arouter (v2 pool client) on $GoPort"
    $goV2 = Start-Logged -Name "arouter-v2" -File $GoExe `
        -Arguments @("serve", "--cli", "--no-autostart", "--config", $goConfigV2) `
        -Environment @{
            LOCALAPPDATA = $LocalAppData
            STORAGE_ENCRYPTION_KEY = "none"
            AI_ROUTER_SESSION_DB = $phaseV2Db
        }
    if (-not (Wait-Http "http://127.0.0.1:$GoPort/v1/models" 30 $adminHeaders)) {
        throw "Go arouter v2 did not become ready; see $Logs/arouter-v2.err.log"
    }

    $chatBodyV2 = '{"model":"mock-model","messages":[{"role":"user","content":"ping interop v2"}]}'
    $chatCountBefore = Get-ProxyChatCount
    $r = Invoke-Curl -Name "go_v2_chat" -Method "POST" -Url "http://127.0.0.1:$GoPort/v1/chat/completions" -Headers $adminHeaders -Body $chatBodyV2
    Test-StatusBody -Case "Go chat via Rust pool (v2)" -Request "POST go /v1/chat/completions -> rust pool v2 -> mock" -Expected '200 "mock ok"' -Result $r -ExpectedStatus 200 -Contains @('"content":"mock ok"') | Out-Null
    $chatCountAfter = Get-ProxyChatCount
    Add-Check -Case "request path proof (v2)" -Request "lane proxy log after v2 chat" -Expected "POST /v1/chat/completions status=200 via lane proxy" -Status $r.status -Body "" -Pass ($chatCountAfter -gt $chatCountBefore) -Detail "chat_rows=$chatCountBefore->$chatCountAfter log=$ProxyLog"
    $v2ApiLogged = [bool](Select-String -Path (Join-Path $Logs "arouter-v2.err.log") -Pattern 'pool: api=v2' -Quiet)
    Add-Check -Case "Go selected pool API v2" -Request "arouter-v2.err.log" -Expected "pool: api=v2" -Status "" -Body "" -Pass $v2ApiLogged -Detail ""

    $streamBody = '{"model":"mock-model","stream":true,"messages":[{"role":"user","content":"ping stream v2"}]}'
    $r = Invoke-Curl -Name "go_v2_stream" -Method "POST" -Url "http://127.0.0.1:$GoPort/v1/chat/completions" -Headers $adminHeaders -Body $streamBody
    Test-StatusBody -Case "Go streaming chat via Rust pool (v2)" -Request "POST go /v1/chat/completions stream=true" -Expected "200 SSE with mock ok and [DONE]" -Result $r -ExpectedStatus 200 -Contains @('data:', '"content":"mock ok"', '[DONE]') | Out-Null

    # ------------------------------------------------------------ live guard

    $liveAfter = Get-LiveSnapshot
    $liveAfter | ConvertTo-Json -Depth 6 | Set-Content -Encoding UTF8 (Join-Path $Logs "live-ports-after.json")
    $beforeSig = (@($liveBefore | ForEach-Object { "$($_.port):$($_.pid)" } | Sort-Object) -join ",")
    $afterSig = (@($liveAfter | ForEach-Object { "$($_.port):$($_.pid)" } | Sort-Object) -join ",")
    Add-Check -Case "live listeners unchanged" -Request "psutil TCP listener table :8787,:9001 before/after" -Expected "same listener PIDs" `
        -Status "" -Body ($liveAfter | ConvertTo-Json -Depth 6 -Compress) -Pass ($beforeSig -eq $afterSig) `
        -Detail "before=$beforeSig after=$afterSig"

    $ownPids = @($script:Owned | ForEach-Object { [int]$_.pid })
    $livePids = @($liveAfter | ForEach-Object { [int]$_.pid })
    $overlap = @($ownPids | Where-Object { $livePids -contains $_ })
    Add-Check -Case "no test process owns a live port" -Request "owned PIDs vs live listener PIDs" -Expected "empty intersection" `
        -Status "" -Body "" -Pass ($overlap.Count -eq 0) -Detail "owned=$($ownPids -join ',') live=$($livePids -join ',') overlap=$($overlap -join ',')"
}
finally {
    $ownedSnapshot = @($script:Launched)
    if (-not $KeepProcesses) {
        Write-Host "stopping owned test processes"
        Stop-Owned
    }
    Start-Sleep -Milliseconds 500
    if (-not $KeepProcesses) {
        $stillBusy = @()
        $portsToCheck = New-Object System.Collections.Generic.List[int]
        foreach ($p in @($GoPort, $WrouterPort, $MockPort, $HubPort)) { $portsToCheck.Add([int]$p) }
        foreach ($p in $ProxyBase..($ProxyBase + $Size - 1)) { $portsToCheck.Add([int]$p) }
        foreach ($port in $portsToCheck) {
            if (-not (Test-PortFree $port)) { $stillBusy += $port }
        }
        Add-Check -Case "test ports released" -Request "bind test after Stop-Owned" -Expected "all interop ports free" -Status "" -Body "" -Pass ($stillBusy.Count -eq 0) -Detail "busy=$($stillBusy -join ',')"
    }

    $portsInfo | ConvertTo-Json -Depth 6 | Set-Content -Encoding UTF8 (Join-Path $Logs "ports-used.json")
    $ownedSnapshot | ConvertTo-Json -Depth 6 | Set-Content -Encoding UTF8 (Join-Path $Logs "pids-final.json")
    $script:Results | ConvertTo-Json -Depth 8 | Set-Content -Encoding UTF8 (Join-Path $Logs "results.json")

    $md = New-Object System.Text.StringBuilder
    [void]$md.AppendLine("| # | case | request | expected | status | result |")
    [void]$md.AppendLine("|---|------|---------|----------|--------|--------|")
    $i = 0
    foreach ($row in $script:Results) {
        $i++
        $mark = if ($row.pass) { "PASS" } else { "FAIL" }
        [void]$md.AppendLine("| $i | $($row.case) | $($row.request) | $($row.expected) | $($row.status) | $mark |")
    }
    Write-Utf8NoBom (Join-Path $Logs "summary.md") $md.ToString()

    $passed = @($script:Results | Where-Object { $_.pass }).Count
    $failed = @($script:Results | Where-Object { -not $_.pass }).Count
    Write-Host ""
    Write-Host "interop result: $passed passed, $failed failed"
    foreach ($row in $script:Results) {
        $mark = if ($row.pass) { "PASS" } else { "FAIL" }
        Write-Host ("[{0}] {1} :: {2} :: status={3} {4}" -f $mark, $row.case, $row.request, $row.status, $row.detail)
    }
    Write-Host "evidence: $Logs"
    $script:ExitCode = if ($failed -gt 0) { 1 } else { 0 }
}

exit $script:ExitCode
