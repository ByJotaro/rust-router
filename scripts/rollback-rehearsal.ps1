# Rollback rehearsal: Rust stack -> Go oracle -> Rust stack on isolated ports.
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/rollback-rehearsal.ps1
#   powershell ... -File scripts/rollback-rehearsal.ps1 -KeepProcesses
#
# The rehearsal never touches the live block (9001/8787/1080/8118 and their
# process identities). It binds only loopback test ports from 28000-28099,
# copies the checked-in example configs into a scratch directory, starts the
# Rust mock upstream + Rust wrouter + Rust arouter, proves a chat, starts the
# Go ai-router oracle against the same mock provider and against the Rust mock
# pool, then performs the real rollback: stop Rust, start Go on the same
# gateway port, verify, stop Go, start Rust again, verify.
#
# Evidence (configs, logs, bodies, results.json, summary.md) is written under
# D:/OMP_TMP/rr-rollback-rehearsal-<stamp>. The script stops only processes it
# started, and only after matching the executable path. It never edits a live
# config, state database or listener.
param(
    [string]$DataRoot = "",
    [string]$RustDir = "",
    [string]$GoExe = "D:/src/ai-router/ai-router.exe",
    [switch]$KeepProcesses
)

$ErrorActionPreference = "Stop"

$repo = (Resolve-Path (Join-Path $PSScriptRoot "..")).Path
if (-not $RustDir) { $RustDir = Join-Path $repo "dist" }
if (-not $DataRoot) { $DataRoot = Join-Path "D:/OMP_TMP" ("rr-rollback-rehearsal-" + (Get-Date -Format "yyyyMMdd-HHmmss")) }
$DataRoot = [IO.Path]::GetFullPath($DataRoot)
$Logs = Join-Path $DataRoot "logs"
$ConfigDir = Join-Path $DataRoot "config"
$GoLocalAppData = Join-Path $DataRoot "go-localappdata"
$WrouterData = Join-Path $DataRoot "wrouter-data"
$ArouterData = Join-Path $DataRoot "arouter-data"
New-Item -ItemType Directory -Force -Path $Logs, $ConfigDir, $GoLocalAppData, $WrouterData, $ArouterData | Out-Null

# Test ports only. The live block and other agents' stands are refused.
$GatewayPort = 28051
$UiPort = 28052
$PoolPort = 28053
$MockPort = 28054
$GoProbePort = 28055
$LaneBase = 28070
$LaneCount = 2
$LivePorts = @(8787, 9001, 9002, 1080, 8118) + (8750..8769) + (8250..8269) + (17890..17890)
$TestPorts = @($GatewayPort, $UiPort, $PoolPort, $MockPort, $GoProbePort) + ($LaneBase..($LaneBase + $LaneCount - 1))
foreach ($port in $TestPorts) {
    if ($LivePorts -contains $port) { throw "test port $port is in the live block" }
    if ($port -lt 28000 -or $port -gt 28099) { throw "test port $port is outside 28000-28099" }
}

$script:Results = @()
$script:Owned = @()
$script:Failed = 0

function Write-Utf8NoBom([string]$Path, [string]$Text) {
    [IO.File]::WriteAllText($Path, $Text, (New-Object System.Text.UTF8Encoding($false)))
}

function Add-Check([string]$Case, [string]$Expected, $Observed, [bool]$Pass, [string]$Detail = "") {
    $row = [pscustomobject]@{
        case = $Case
        expected = $Expected
        observed = [string]$Observed
        pass = $Pass
        detail = $Detail
    }
    $script:Results += $row
    if (-not $Pass) { $script:Failed++ }
    $mark = if ($Pass) { "PASS" } else { "FAIL" }
    Write-Host ("[{0}] {1} :: {2} :: {3}" -f $mark, $Case, $Expected, $Observed)
}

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

function Wait-Http([string]$Url, [int]$Seconds = 30, [string[]]$Headers = @(), [int]$Want = 200) {
    $deadline = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $deadline) {
        $curlArgs = @("-s", "-m", "2", "-o", "NUL", "-w", "%{http_code}")
        foreach ($header in $Headers) { $curlArgs += @("-H", $header) }
        $curlArgs += $Url
        $code = & curl.exe @curlArgs 2>$null
        if ("$code" -eq "$Want") { return $true }
        Start-Sleep -Milliseconds 250
    }
    return $false
}

function Wait-PortFree([int]$Port, [int]$Seconds = 20) {
    $deadline = (Get-Date).AddSeconds($Seconds)
    while ((Get-Date) -lt $deadline) {
        if (Test-PortFree $Port) { return $true }
        Start-Sleep -Milliseconds 250
    }
    return $false
}

function Start-Logged([string]$Name, [string]$File, [string[]]$Arguments, [hashtable]$Environment = @{}) {
    $outLog = Join-Path $Logs "$Name.out.log"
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
    $record = [pscustomobject]@{ name = $Name; pid = $process.Id; path = [IO.Path]::GetFullPath($File) }
    $script:Owned += $record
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
        if ([string]::Equals($actual, $record.path, [StringComparison]::OrdinalIgnoreCase)) {
            Stop-Process -Id $record.pid -Force -ErrorAction SilentlyContinue
            Write-Host "stopped $($record.name) pid=$($record.pid)"
        } else {
            Write-Warning "pid $($record.pid) now belongs to $actual; not stopping it"
        }
    }
    $script:Owned = @()
}

function Invoke-Chat([string]$Name, [int]$Port, [string]$Token, [string]$Model = "mock") {
    $bodyFile = Join-Path $Logs "$Name.request.json"
    $outFile = Join-Path $Logs "$Name.body.json"
    Write-Utf8NoBom $bodyFile ('{"model":"' + $Model + '","messages":[{"role":"user","content":"rollback rehearsal"}]}')
    $code = & curl.exe -s -m 20 -o $outFile -w '%{http_code}' `
        -H "Authorization: Bearer $Token" -H "Content-Type: application/json" `
        --data-binary "@$bodyFile" "http://127.0.0.1:$Port/v1/chat/completions"
    $text = ""
    if (Test-Path $outFile) { $text = [IO.File]::ReadAllText($outFile) }
    return [pscustomobject]@{ status = "$code"; body = $text }
}

function Get-Json([string]$Name, [string]$Url, [string[]]$Headers = @()) {
    $outFile = Join-Path $Logs "$Name.body.json"
    $curlArgs = @("-s", "-m", "5", "-o", $outFile, "-w", "%{http_code}")
    foreach ($header in $Headers) { $curlArgs += @("-H", $header) }
    $curlArgs += $Url
    $code = & curl.exe @curlArgs 2>$null
    $text = ""
    if (Test-Path $outFile) { $text = [IO.File]::ReadAllText($outFile) }
    return [pscustomobject]@{ status = "$code"; body = $text }
}

function Get-LiveSnapshot {
    $rows = @()
    foreach ($port in @(8787, 9001)) {
        $connections = @(Get-NetTCPConnection -State Listen -LocalPort $port -ErrorAction SilentlyContinue)
        if ($connections.Count -eq 0) {
            $rows += [pscustomobject]@{ port = $port; pid = $null; process = $null }
        } else {
            foreach ($connection in $connections) {
                $owner = Get-Process -Id $connection.OwningProcess -ErrorAction SilentlyContinue
                $rows += [pscustomobject]@{ port = $port; pid = [int]$connection.OwningProcess; process = $(if ($owner) { $owner.ProcessName } else { $null }) }
            }
        }
    }
    return $rows
}

function Get-LiveDaemons {
    # Read-only identity of the installed live daemons. The :9001/:8787
    # listeners are known to flap on this host while the processes persist, so
    # the no-live guard compares process identity, not listener presence.
    $paths = @(
        (Join-Path $env:LOCALAPPDATA 'ai-router\ai-router.exe'),
        (Join-Path $env:LOCALAPPDATA 'warp-router\warp-router.exe')
    )
    $rows = @()
    foreach ($process in @(Get-CimInstance Win32_Process -ErrorAction SilentlyContinue | Where-Object { $_.ExecutablePath -and ($paths -contains [string]$_.ExecutablePath) })) {
        $rows += [pscustomobject]@{ pid = [int]$process.ProcessId; name = [string]$process.Name; path = [string]$process.ExecutablePath }
    }
    return @($rows | Sort-Object pid)
}

function Copy-ExampleConfig([string]$Source, [string]$Destination, [hashtable]$Replacements) {
    $text = [IO.File]::ReadAllText($Source)
    foreach ($key in $Replacements.Keys) {
        $text = $text.Replace($key, [string]$Replacements[$key])
    }
    Write-Utf8NoBom $Destination $text
}

function Write-GoConfig([string]$Path, [int]$Port, [string]$PoolApi = "") {
    $template = "D:/src/ai-router/config.example.yaml"
    if (-not (Test-Path -LiteralPath $template)) { throw "Go example config not found: $template" }
    $text = [IO.File]::ReadAllText($template)
    $transport = if ($PoolApi) { @"
    transport:
      mode: pool
      api_url: http://127.0.0.1:$PoolPort
      token: test-only-wrouter-token
      pool_api: $PoolApi
      fanout: 1
      rounds: 1
      cooldown_s: 5
      per_request: true
      direct_fallback: false
      allow_home_ip_direct: false
      wait_for_lease_s: 10
"@ } else { "    transport:`n      mode: direct`n" }
    $providerBlock = @"
providers:
  mock:
    type: openai-compatible
    base_url: http://127.0.0.1:$MockPort/v1
    api_keys: [rehearsal-dummy-key]
    models: [mock]
$transport
"@
    # Replace the whole example provider table, keep the rest of the Go schema.
    $text = [regex]::Replace($text, '(?ms)^providers:.*?^keys:', ($providerBlock.TrimEnd() + "`n`nkeys:"))
    $text = $text.Replace('port: 9001', "port: $Port")
    $text = $text.Replace('admin_token: <auto-generated, 64 hex>', 'admin_token: rehearsal-admin-token')
    $text = $text.Replace('register: true', 'register: false')
    Write-Utf8NoBom $Path $text
}

# ---------------------------------------------------------------- preflight

foreach ($exe in @((Join-Path $RustDir "wrouter.exe"), (Join-Path $RustDir "arouter.exe"), (Join-Path $RustDir "mockup.exe"), $GoExe)) {
    if (-not (Test-Path -LiteralPath $exe)) { throw "binary not found: $exe" }
}
$busy = @($TestPorts | Where-Object { -not (Test-PortFree $_) })
if ($busy.Count -gt 0) { throw "rehearsal port(s) already busy: $($busy -join ', ')" }

$liveBefore = Get-LiveSnapshot
Write-Utf8NoBom (Join-Path $Logs "live-ports-before.json") ($liveBefore | ConvertTo-Json -Depth 4)
$liveDaemonsBefore = Get-LiveDaemons
Write-Utf8NoBom (Join-Path $Logs "live-daemons-before.json") ($liveDaemonsBefore | ConvertTo-Json -Depth 4)

$hashes = [ordered]@{}
foreach ($exe in @((Join-Path $RustDir "wrouter.exe"), (Join-Path $RustDir "arouter.exe"), (Join-Path $RustDir "mockup.exe"), $GoExe)) {
    $hashes[[IO.Path]::GetFileName($exe)] = (Get-FileHash -Algorithm MD5 -LiteralPath $exe).Hash.ToLower()
}
Write-Utf8NoBom (Join-Path $Logs "binary-md5.json") ($hashes | ConvertTo-Json)

# ---------------------------------------------------------------- configs

$rustWarp = Join-Path $ConfigDir "wrouter.yaml"
Copy-ExampleConfig (Join-Path $repo "examples/wrouter.yaml") $rustWarp @{
    'port: 18787' = "port: $PoolPort"
    'base_socks: 28000' = 'base_socks: 28060'
    'base_http: 28050' = "base_http: $LaneBase"
}
$rustAi = Join-Path $ConfigDir "arouter.yaml"
Copy-ExampleConfig (Join-Path $repo "examples/arouter.yaml") $rustAi @{
    'listen: 127.0.0.1:19001' = "listen: 127.0.0.1:$GatewayPort"
    'ui_listen: 127.0.0.1:19002' = "ui_listen: 127.0.0.1:$UiPort"
    'mock: true' = 'mock: false'
    '127.0.0.1:19100' = "127.0.0.1:$MockPort"
    'data_root: .run/docs-arouter' = "data_root: $ArouterData"
}
$goDirect = Join-Path $ConfigDir "go-direct.yaml"
Write-GoConfig $goDirect $GoProbePort
$goRollback = Join-Path $ConfigDir "go-rollback.yaml"
Write-GoConfig $goRollback $GatewayPort
$goPool = Join-Path $ConfigDir "go-pool-v2.yaml"
Write-GoConfig $goPool $GoProbePort "v2"

$laneProxy = Join-Path $DataRoot "lane_proxy.py"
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
    def log_message(self, *args): pass
    def _proxy(self):
        target = self.path
        parts = urllib.parse.urlsplit(target)
        if not parts.scheme:
            parts = urllib.parse.urlsplit("http://" + self.headers.get("Host", "127.0.0.1") + target)
        host = parts.hostname or "127.0.0.1"
        port = parts.port or 80
        path = parts.path or "/"
        if parts.query: path += "?" + parts.query
        length = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(length) if length else b""
        headers = {}
        for k, v in self.headers.items():
            if k.lower() in ("proxy-connection", "proxy-authorization", "connection", "host", "content-length"): continue
            headers[k] = v
        headers["Host"] = parts.netloc
        headers["Connection"] = "close"
        try:
            conn = http.client.HTTPConnection(host, port, timeout=30)
            conn.request(self.command, path, body=body, headers=headers)
            resp = conn.getresponse()
            data = resp.read()
            status, reason, rheaders = resp.status, resp.reason, resp.getheaders()
            conn.close()
        except Exception as exc:
            self.send_error(502, str(exc)); return
        self.send_response(status, reason)
        for k, v in rheaders:
            if k.lower() in ("transfer-encoding", "connection", "content-length", "keep-alive"): continue
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.wfile.write(data)
        self.close_connection = True
        log({"port": self.server.server_address[1], "method": self.command, "target": target,
             "status": status, "req_bytes": len(body), "resp_bytes": len(data), "provider_path": path})
    do_GET = do_POST = do_PUT = do_DELETE = do_PATCH = _proxy
class Server(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
servers = []
for port in PORTS:
    srv = Server(("127.0.0.1", port), Handler)
    servers.append(srv)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
print(json.dumps({"ok": True, "ports": PORTS}), flush=True)
for srv in servers:
    srv.serve_forever()
'@
Write-Utf8NoBom $laneProxy $proxySource

$portsInfo = [ordered]@{
    gateway = $GatewayPort; ui = $UiPort; pool = $PoolPort; mock = $MockPort
    go_probe = $GoProbePort; lanes = ($LaneBase..($LaneBase + $LaneCount - 1))
    data_root = $DataRoot
}
Write-Utf8NoBom (Join-Path $Logs "ports.json") ($portsInfo | ConvertTo-Json)
Write-Host ("rollback rehearsal: rust={0} go={1} ports={2}" -f $RustDir, $GoExe, (($TestPorts | ForEach-Object { "$_" }) -join ","))

try {
    # ------------------------------------------------------------ Rust up
    $mock = Start-Logged "mockup" (Join-Path $RustDir "mockup.exe") @() @{ MOCKUP_ADDR = "127.0.0.1:$MockPort" }
    if (-not (Wait-Http "http://127.0.0.1:$MockPort/health" 20)) { throw "mock upstream not ready; see $Logs/mockup.err.log" }

    $wrouter = Start-Logged "wrouter" (Join-Path $RustDir "wrouter.exe") @("--config", $rustWarp, "--data-root", $WrouterData)
    if (-not (Wait-Http "http://127.0.0.1:$PoolPort/health" 20)) { throw "wrouter not ready; see $Logs/wrouter.err.log" }

    $arouter = Start-Logged "arouter" (Join-Path $RustDir "arouter.exe") @("--config", $rustAi, "--data-root", $ArouterData)
    if (-not (Wait-Http "http://127.0.0.1:$GatewayPort/healthz" 20)) { throw "arouter not ready; see $Logs/arouter.err.log" }

    $poolHealth = Get-Json "rust-pool-health" "http://127.0.0.1:$PoolPort/api/v1/pool/health" @("Authorization: Bearer test-only-wrouter-token")
    Add-Check "rust pool health" "200 with up=2" "status=$($poolHealth.status) body=$($poolHealth.body.Trim())" ($poolHealth.status -eq "200" -and $poolHealth.body -match '"up":2')

    $rustChat = Invoke-Chat "rust-chat" $GatewayPort "test-only-admin-token"
    Add-Check "rust gateway chat" "200 mock ok" "status=$($rustChat.status) body=$($rustChat.body.Trim())" ($rustChat.status -eq "200" -and $rustChat.body -match 'mock ok')

    # ------------------------------------------------------------ Go oracle beside Rust
    $goEnv = @{
        LOCALAPPDATA = $GoLocalAppData
        STORAGE_ENCRYPTION_KEY = "none"
        AI_ROUTER_SESSION_DB = (Join-Path $DataRoot "go-direct-session.db")
    }
    $go = Start-Logged "go-direct" $GoExe @("serve", "--cli", "--no-autostart", "--config", $goDirect) $goEnv
    if (-not (Wait-Http "http://127.0.0.1:$GoProbePort/v1/models" 30 @("Authorization: Bearer rehearsal-admin-token"))) { throw "Go direct not ready; see $Logs/go-direct.err.log" }
    $goChat = Invoke-Chat "go-direct-chat" $GoProbePort "rehearsal-admin-token"
    Add-Check "Go oracle direct chat beside Rust" "200 mock ok" "status=$($goChat.status) body=$($goChat.body.Trim())" ($goChat.status -eq "200" -and $goChat.body -match 'mock ok')
    $goProcess = Get-Process -Id $go.Id -ErrorAction SilentlyContinue
    if ($goProcess) { Stop-Process -Id $go.Id -Force -ErrorAction SilentlyContinue }
    $script:Owned = @($script:Owned | Where-Object { $_.pid -ne $go.Id })
    if (-not (Wait-PortFree $GoProbePort 20)) { throw "Go probe port $GoProbePort did not free" }

    # ------------------------------------------------------------ Go through Rust pool
    $proxy = Start-Logged "lane-proxy" (Get-Command python).Source (@($laneProxy, (Join-Path $Logs "lane-proxy.jsonl")) + @($LaneBase..($LaneBase + $LaneCount - 1) | ForEach-Object { "$_" }))
    Start-Sleep -Milliseconds 800
    $goPoolEnv = @{
        LOCALAPPDATA = $GoLocalAppData
        STORAGE_ENCRYPTION_KEY = "none"
        AI_ROUTER_SESSION_DB = (Join-Path $DataRoot "go-pool-session.db")
    }
    $goPool = Start-Logged "go-pool-v2" $GoExe @("serve", "--cli", "--no-autostart", "--config", $goPool) $goPoolEnv
    if (-not (Wait-Http "http://127.0.0.1:$GoProbePort/v1/models" 30 @("Authorization: Bearer rehearsal-admin-token"))) { throw "Go pool client not ready; see $Logs/go-pool-v2.err.log" }
    $poolChat = Invoke-Chat "go-pool-chat" $GoProbePort "rehearsal-admin-token"
    Add-Check "Go oracle chat via Rust mock pool (v2)" "200 mock ok" "status=$($poolChat.status) body=$($poolChat.body.Trim())" ($poolChat.status -eq "200" -and $poolChat.body -match 'mock ok')
    $proxyLog = Join-Path $Logs "lane-proxy.jsonl"
    $laneOk = $false
    if (Test-Path $proxyLog) {
        foreach ($line in Get-Content $proxyLog) {
            try { $row = $line | ConvertFrom-Json; if ($row.provider_path -eq "/v1/chat/completions" -and $row.status -eq 200) { $laneOk = $true } } catch { }
        }
    }
    Add-Check "Go pool request used a Rust lane" "lane proxy logged POST /v1/chat/completions 200" "lane_rows=$laneOk" $laneOk
    $goPoolProcess = Get-Process -Id $goPool.Id -ErrorAction SilentlyContinue
    if ($goPoolProcess) { Stop-Process -Id $goPool.Id -Force -ErrorAction SilentlyContinue }
    $script:Owned = @($script:Owned | Where-Object { $_.pid -ne $goPool.Id })
    $proxyProcess = Get-Process -Id $proxy.Id -ErrorAction SilentlyContinue
    if ($proxyProcess) { Stop-Process -Id $proxy.Id -Force -ErrorAction SilentlyContinue }
    $script:Owned = @($script:Owned | Where-Object { $_.pid -ne $proxy.Id })
    if (-not (Wait-PortFree $GoProbePort 20)) { throw "Go pool probe port $GoProbePort did not free" }

    # ------------------------------------------------------------ rollback
    Write-Host "rollback: stopping Rust arouter and wrouter"
    foreach ($record in @($script:Owned | Where-Object { $_.name -in @('arouter', 'wrouter') })) {
        $process = Get-Process -Id $record.pid -ErrorAction SilentlyContinue
        if ($process -and [string]::Equals([IO.Path]::GetFullPath($process.Path), $record.path, [StringComparison]::OrdinalIgnoreCase)) {
            Stop-Process -Id $record.pid -Force -ErrorAction SilentlyContinue
        }
    }
    $script:Owned = @($script:Owned | Where-Object { $_.name -notin @('arouter', 'wrouter') })
    $rustStopped = (Wait-PortFree $GatewayPort 20) -and (Wait-PortFree $PoolPort 20)
    Add-Check "stop Rust releases gateway and pool ports" "both ports free" "gateway_free=$(Test-PortFree $GatewayPort) pool_free=$(Test-PortFree $PoolPort)" $rustStopped

    $rollbackEnv = @{
        LOCALAPPDATA = $GoLocalAppData
        STORAGE_ENCRYPTION_KEY = "none"
        AI_ROUTER_SESSION_DB = (Join-Path $DataRoot "go-rollback-session.db")
    }
    $goRollbackProc = Start-Logged "go-rollback" $GoExe @("serve", "--cli", "--no-autostart", "--config", $goRollback) $rollbackEnv
    if (-not (Wait-Http "http://127.0.0.1:$GatewayPort/v1/models" 30 @("Authorization: Bearer rehearsal-admin-token"))) { throw "Go rollback not ready; see $Logs/go-rollback.err.log" }
    $rollbackChat = Invoke-Chat "go-rollback-chat" $GatewayPort "rehearsal-admin-token"
    Add-Check "rollback: Go serves the same gateway port" "200 mock ok" "status=$($rollbackChat.status) body=$($rollbackChat.body.Trim())" ($rollbackChat.status -eq "200" -and $rollbackChat.body -match 'mock ok')
    $rollbackPoolAbsent = Test-PortFree $PoolPort
    Add-Check "rollback: Rust pool listener is gone" "pool port free while Go serves" "pool_free=$rollbackPoolAbsent" $rollbackPoolAbsent

    Write-Host "roll forward: stopping Go and restarting Rust"
    $goRollbackProcess = Get-Process -Id $goRollbackProc.Id -ErrorAction SilentlyContinue
    if ($goRollbackProcess) { Stop-Process -Id $goRollbackProc.Id -Force -ErrorAction SilentlyContinue }
    $script:Owned = @($script:Owned | Where-Object { $_.pid -ne $goRollbackProc.Id })
    if (-not (Wait-PortFree $GatewayPort 20)) { throw "gateway port $GatewayPort did not free after Go stop" }

    $wrouter2 = Start-Logged "wrouter-rollforward" (Join-Path $RustDir "wrouter.exe") @("--config", $rustWarp, "--data-root", $WrouterData)
    if (-not (Wait-Http "http://127.0.0.1:$PoolPort/health" 20)) { throw "wrouter roll-forward not ready; see $Logs/wrouter-rollforward.err.log" }
    $arouter2 = Start-Logged "arouter-rollforward" (Join-Path $RustDir "arouter.exe") @("--config", $rustAi, "--data-root", $ArouterData)
    if (-not (Wait-Http "http://127.0.0.1:$GatewayPort/healthz" 20)) { throw "arouter roll-forward not ready; see $Logs/arouter-rollforward.err.log" }
    $rollForwardChat = Invoke-Chat "rust-rollforward-chat" $GatewayPort "test-only-admin-token"
    Add-Check "roll forward: Rust serves again" "200 mock ok" "status=$($rollForwardChat.status) body=$($rollForwardChat.body.Trim())" ($rollForwardChat.status -eq "200" -and $rollForwardChat.body -match 'mock ok')
}
finally {
    $ownedSnapshot = @($script:Owned | ForEach-Object { [int]$_.pid })
    if (-not $KeepProcesses) { Stop-Owned }
    Start-Sleep -Milliseconds 400
    $busyAfter = @($TestPorts | Where-Object { -not (Test-PortFree $_) })
    Add-Check "rehearsal ports released" "all test ports free" "busy=$($busyAfter -join ',')" ($busyAfter.Count -eq 0)

    $liveAfter = Get-LiveSnapshot
    Write-Utf8NoBom (Join-Path $Logs "live-ports-after.json") ($liveAfter | ConvertTo-Json -Depth 4)
    $liveDaemonsAfter = Get-LiveDaemons
    Write-Utf8NoBom (Join-Path $Logs "live-daemons-after.json") ($liveDaemonsAfter | ConvertTo-Json -Depth 4)
    $daemonsBeforeSig = (@($liveDaemonsBefore | ForEach-Object { "$($_.pid):$($_.name):$($_.path)" } | Sort-Object) -join ",")
    $daemonsAfterSig = (@($liveDaemonsAfter | ForEach-Object { "$($_.pid):$($_.name):$($_.path)" } | Sort-Object) -join ",")
    $listenersBefore = (@($liveBefore | ForEach-Object { "$($_.port):$($_.pid)" } | Sort-Object) -join ",")
    $listenersAfter = (@($liveAfter | ForEach-Object { "$($_.port):$($_.pid)" } | Sort-Object) -join ",")
    Add-Check "live daemon processes unchanged" "same installed ai-router/warp-router PIDs" "before=$daemonsBeforeSig after=$daemonsAfterSig" ($daemonsBeforeSig -eq $daemonsAfterSig)
    Add-Check "live listener observation" "recorded; listeners may flap while the daemons persist" "before=$listenersBefore after=$listenersAfter" $true
    $ownedOnLive = @($liveAfter | Where-Object { $_.pid -and ($ownedSnapshot -contains [int]$_.pid) })
    Add-Check "no owner of a live listener" "test PIDs never appear as :8787/:9001 listener owners" "owned=$($ownedSnapshot -join ',') overlap=$($ownedOnLive.Count)" ($ownedOnLive.Count -eq 0)

    Write-Utf8NoBom (Join-Path $Logs "results.json") ($script:Results | ConvertTo-Json -Depth 6)
    $md = New-Object System.Text.StringBuilder
    [void]$md.AppendLine("| # | case | expected | observed | result |")
    [void]$md.AppendLine("|---|------|----------|----------|--------|")
    $i = 0
    foreach ($row in $script:Results) {
        $i++
        $mark = if ($row.pass) { "PASS" } else { "FAIL" }
        [void]$md.AppendLine("| $i | $($row.case) | $($row.expected) | $($row.observed) | $mark |")
    }
    Write-Utf8NoBom (Join-Path $Logs "summary.md") $md.ToString()
    Write-Host ""
    Write-Host ("rehearsal result: {0} passed, {1} failed" -f (@($script:Results | Where-Object { $_.pass }).Count), $script:Failed)
    Write-Host "evidence: $Logs"
}

if ($script:Failed -gt 0) { exit 1 }
exit 0
