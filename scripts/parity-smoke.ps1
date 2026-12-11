# End-to-end parity smoke for the Rust stand. Test ports only.
# Run after building the workspace:
#   cargo build -p arouter -p wrouter -p panel
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/parity-smoke.ps1
[CmdletBinding()]
param(
    [switch]$KeepRunning
)

$ErrorActionPreference = 'Stop'
$repo = Split-Path -Parent $PSScriptRoot
Set-Location $repo
$run = if ($env:RR_STAND_ROOT) { $env:RR_STAND_ROOT } else { 'D:\OMP_TMP\rust-router-stand' }
$target = if ($env:CARGO_TARGET_DIR) { $env:CARGO_TARGET_DIR } else { 'D:/OMP_TMP/rust-router-stand-target' }
$bin = Join-Path $target 'debug'
$ui = 'http://127.0.0.1:19002'
$gw = 'http://127.0.0.1:19001'
$wr = 'http://127.0.0.1:18787'
$uiToken = 'test-only-ui-token'
$adminToken = 'test-only-admin-token'
$poolToken = 'test-only-wrouter-token'

function Fail([string]$msg) { throw "PARITY FAIL: $msg" }
function Ok([string]$msg) { Write-Host "ok  $msg" }
function Assert([bool]$cond, [string]$msg) { if (-not $cond) { Fail $msg } }

function Invoke-Ui([hashtable]$action) {
    $body = $action | ConvertTo-Json -Depth 20 -Compress
    $r = Invoke-RestMethod -Uri "$ui/api/v1/ui/actions" -Method Post `
        -Headers @{ Authorization = "Bearer $uiToken"; 'Content-Type' = 'application/json' } `
        -Body $body -TimeoutSec 120
    return $r
}

function Get-Snapshot {
    return Invoke-RestMethod -Uri "$ui/api/v1/ui/snapshot" -Headers @{ Authorization = "Bearer $uiToken" } -TimeoutSec 30
}

function Post-Chat([string]$model) {
    $body = @{
        model = $model
        messages = @(@{ role = 'user'; content = 'say ok' })
        stream = $false
        max_tokens = 16
    } | ConvertTo-Json -Depth 10 -Compress
    try {
        $r = Invoke-RestMethod -Uri "$gw/v1/chat/completions" -Method Post `
            -Headers @{ Authorization = "Bearer $adminToken"; 'Content-Type' = 'application/json' } `
            -Body $body -TimeoutSec 120
        return $r
    } catch {
        $detail = $_.ErrorDetails.Message
        Fail "chat $model failed: $detail"
    }
}

function Wait-Health([string]$url) {
    $deadline = (Get-Date).AddSeconds(60)
    while ((Get-Date) -lt $deadline) {
        try {
            $r = Invoke-WebRequest -UseBasicParsing -Uri $url -TimeoutSec 2
            if ($r.StatusCode -eq 200) { return }
        } catch { }
        Start-Sleep -Milliseconds 300
    }
    Fail "health timeout: $url"
}

& (Join-Path $PSScriptRoot 'stand.ps1') -Stop | Out-Null
if (-not (Test-Path -LiteralPath (Join-Path $bin 'arouter.exe'))) {
    Fail "missing $bin\arouter.exe; build the workspace first"
}
& (Join-Path $PSScriptRoot 'stand.ps1') -NoBuild
if ($LASTEXITCODE -ne 0) { Fail "stand failed to start" }
try {
    Wait-Health "$wr/healthz"
    Wait-Health "$gw/healthz"

    # 1. Add provider, then partial edit must preserve unrelated fields.
    $r = Invoke-Ui @{
        action = 'upsert_provider'; name = 'smoke'; base_url = 'http://127.0.0.1:19100/v1'
        models = @('mock-text'); api_keys = @(); transport = 'direct'; auth_mode = 'public'
    }
    Assert $r.ok "add provider: $($r.message)"
    $snap = Get-Snapshot
    $p = $snap.providers | Where-Object { $_.name -eq 'smoke' }
    Assert ($null -ne $p) 'provider missing after add'
    Assert ($p.auth_mode -eq 'public') "auth_mode lost on add: '$($p.auth_mode)'"
    $r = Invoke-Ui @{ action = 'upsert_provider'; name = 'smoke'; base_url = 'http://127.0.0.1:19100/v1'; models = @('mock-text') }
    Assert $r.ok "partial provider edit: $($r.message)"
    $snap = Get-Snapshot
    $p = $snap.providers | Where-Object { $_.name -eq 'smoke' }
    Assert ($p.auth_mode -eq 'public') "partial edit wiped auth_mode: '$($p.auth_mode)'"
    Assert (($p.models -contains 'mock-text')) 'partial edit lost models'
    Ok 'provider add + partial edit'

    # 2. Data plane through the new provider.
    $chat = Post-Chat 'smoke/mock-text'
    Assert ($chat.choices[0].message.content.Length -gt 0) 'empty chat completion'
    Ok 'chat completion via provider'

    # 3. Journal and usage.
    $r = Invoke-Ui @{ action = 'query_requests'; limit = 20; offset = 0; model = 'smoke/mock-text' }
    Assert $r.ok "query_requests: $($r.message)"
    Assert ([int]$r.data.count -ge 1) 'journal did not record the request'
    Assert ($r.data.rows[0].requested_model -eq 'smoke/mock-text') 'journal row requested_model mismatch'
    $r = Invoke-Ui @{ action = 'usage_analytics'; days = 90 }
    Assert $r.ok "usage_analytics: $($r.message)"
    Assert ($r.data.totals.requests -ge 1) 'usage analytics missed the request'
    $r = Invoke-Ui @{ action = 'export_logs'; kind = 'request'; format = 'csv'; limit = 50; q = 'smoke' }
    Assert $r.ok "export_logs: $($r.message)"
    Assert ($r.data.content -match 'smoke') 'export missing rows'
    Ok 'journal + usage + export'

    # 4. Combos: save, list, dry-run.
    $combo = @{
        name = 'smoke-combo'; model = 'mock-text'
        steps = @(@{ id = '1'; kind = 'step'; provider = 'smoke'; model = 'mock-text'; on = @(); to = ''; stop = $false; quota_only = $false })
    }
    $r = Invoke-Ui @{ action = 'combo_save'; combo = $combo }
    Assert $r.ok "combo_save: $($r.message)"
    $id = [string]$r.data.id
    Assert ($id -ne '') 'combo id missing'
    $r = Invoke-Ui @{ action = 'combo_list' }
    Assert $r.ok "combo_list: $($r.message)"
    Assert (@($r.data.combos | Where-Object { [string]$_.id -eq $id }).Count -eq 1) 'combo missing from list'
    $r = Invoke-Ui @{ action = 'combo_test'; model = 'mock-text'; steps = $combo.steps }
    Assert $r.ok "combo_test: $($r.message)"
    Ok 'combos save/list/test'

    # 5. Bypass catalog is read-only and must be available.
    $r = Invoke-Ui @{ action = 'bypass_catalog' }
    Assert $r.ok "bypass_catalog: $($r.message)"
    Assert ($r.data.catalog.Count -ge 1) 'bypass catalog empty'
    Ok 'bypass catalog'

    # 6. Healthcheck.
    $r = Invoke-Ui @{ action = 'healthcheck'; provider = 'smoke' }
    Assert $r.ok "healthcheck: $($r.message)"
    Assert ($r.data.rows.Count -ge 1) 'healthcheck returned no rows'
    Ok 'healthcheck'

    # 7. Pool stand: /stats is auth-exempt, rotate honors n and returns quickly.
    $stats = Invoke-RestMethod -Uri "$wr/stats" -TimeoutSec 10
    Assert ($null -ne $stats.up) '/stats missing up'
    $t0 = Get-Date
    $rot = Invoke-RestMethod -Uri "$wr/api/v1/pool/rotate?n=2" -Method Post -Headers @{ Authorization = "Bearer $poolToken" } -TimeoutSec 60
    $elapsed = ((Get-Date) - $t0).TotalSeconds
    Assert ($elapsed -lt 60) "rotate blocked for $elapsed s"
    Assert ($null -ne $rot.rotated) 'rotate response missing rotated'
    Ok "pool /stats + rotate n=2 ($([math]::Round($elapsed,1))s)"

    # 8. Panel headless must render the snapshot without panic.
    $panel = Join-Path $bin 'panel.exe'
    if (Test-Path -LiteralPath $panel) {
        & $panel --headless --api $ui --token $uiToken --frames 2 *> $null
        Assert ($LASTEXITCODE -eq 0) "panel headless exited $LASTEXITCODE"
        Ok 'panel headless'
    } else {
        Write-Host 'skip panel headless (binary missing)'
    }

    Write-Host 'PARITY SMOKE PASS'
}
finally {
    if (-not $KeepRunning) { & (Join-Path $PSScriptRoot 'stand.ps1') -Stop | Out-Null }
}
