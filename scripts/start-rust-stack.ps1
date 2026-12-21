# Start the one-process Rust router stack on Windows.
#
#   powershell -NoProfile -ExecutionPolicy Bypass -File scripts/start-rust-stack.ps1
#
# Defaults: wrouter on 127.0.0.1:8787 (socks 1080, http 8118) and the
# gateway on 127.0.0.1:9001 with its UI on 127.0.0.1:9002. The native panel
# opens against those two APIs. Logs and runtime state default to
# D:\rust-router (override with RR_HOME); C: is treated as read-only.
param(
    [switch]$NoPanel,
    [switch]$StopLegacy,
    [switch]$TakeOver,
    [switch]$Restart,
    [switch]$WhatIf,
    [switch]$PreflightOnly
)

$ErrorActionPreference = 'Stop'

# Hard memory caps for the stack processes. A Windows Job Object limit counts
# committed memory; when a leaking process crosses the cap the allocation
# fails inside that process instead of starving Windows / the pagefile.
$script:WrouterMemoryMB = 1536
$script:ArouterMemoryMB = 1536
$script:WatcherMemoryMB = 256
if ($env:RR_WROUTER_MEMORY_MB -match '^\d+$' -and [int]$env:RR_WROUTER_MEMORY_MB -ge 128) { $script:WrouterMemoryMB = [int]$env:RR_WROUTER_MEMORY_MB }
if ($env:RR_AROUTER_MEMORY_MB -match '^\d+$' -and [int]$env:RR_AROUTER_MEMORY_MB -ge 128) { $script:ArouterMemoryMB = [int]$env:RR_AROUTER_MEMORY_MB }
$jobLimitSource = @'
using System;
using System.Runtime.InteropServices;
public static class RustRouterJobLimit {
    [StructLayout(LayoutKind.Sequential)]
    struct IO_COUNTERS { public ulong ReadOperationCount, WriteOperationCount, OtherOperationCount, ReadTransferCount, WriteTransferCount, OtherTransferCount; }
    [StructLayout(LayoutKind.Sequential)]
    struct JOBOBJECT_BASIC_LIMIT_INFORMATION {
        public long PerProcessUserTimeLimit;
        public long PerJobUserTimeLimit;
        public uint LimitFlags;
        public UIntPtr MinimumWorkingSetSize;
        public UIntPtr MaximumWorkingSetSize;
        public uint ActiveProcessLimit;
        public UIntPtr Affinity;
        public uint PriorityClass;
        public uint SchedulingClass;
    }
    [StructLayout(LayoutKind.Sequential)]
    struct JOBOBJECT_EXTENDED_LIMIT_INFORMATION {
        public JOBOBJECT_BASIC_LIMIT_INFORMATION BasicLimitInformation;
        public IO_COUNTERS IoInfo;
        public UIntPtr ProcessMemoryLimit;
        public UIntPtr JobMemoryLimit;
        public UIntPtr PeakProcessMemoryUsed;
        public UIntPtr PeakJobMemoryUsed;
    }
    [DllImport("kernel32.dll", CharSet = CharSet.Unicode, SetLastError = true)]
    static extern IntPtr CreateJobObjectW(IntPtr attrs, string name);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool SetInformationJobObject(IntPtr job, int infoClass, ref JOBOBJECT_EXTENDED_LIMIT_INFORMATION info, uint length);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool AssignProcessToJobObject(IntPtr job, IntPtr process);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern IntPtr OpenProcess(uint access, bool inherit, int pid);
    [DllImport("kernel32.dll", SetLastError = true)]
    static extern bool CloseHandle(IntPtr handle);
    public static int Apply(int pid, long memoryBytes, bool allowBreakaway) {
        IntPtr job = CreateJobObjectW(IntPtr.Zero, null);
        if (job == IntPtr.Zero) return Marshal.GetLastWin32Error();
        try {
            var info = new JOBOBJECT_EXTENDED_LIMIT_INFORMATION();
            info.BasicLimitInformation.LimitFlags = 0x100 | 0x200 | (allowBreakaway ? 0x800u : 0u);
            info.ProcessMemoryLimit = (UIntPtr)(ulong)memoryBytes;
            info.JobMemoryLimit = (UIntPtr)(ulong)memoryBytes;
            if (!SetInformationJobObject(job, 9, ref info, (uint)Marshal.SizeOf(info))) return Marshal.GetLastWin32Error();
            IntPtr h = OpenProcess(0x0001 | 0x0100 | 0x0400, false, pid);
            if (h == IntPtr.Zero) return Marshal.GetLastWin32Error();
            bool ok = AssignProcessToJobObject(job, h);
            int err = ok ? 0 : Marshal.GetLastWin32Error();
            CloseHandle(h);
            return err;
        } finally { CloseHandle(job); }
    }
}
'@
if (-not ('RustRouterJobLimit' -as [type])) { Add-Type -TypeDefinition $jobLimitSource }
function Set-RouterJobLimit {
    param([int]$ProcessId, [int]$LimitMB, [string]$Name, [switch]$AllowBreakaway)
    try {
        $err = [RustRouterJobLimit]::Apply($ProcessId, [int64]$LimitMB * 1MB, $AllowBreakaway.IsPresent)
        if ($err -ne 0) {
            Write-Warning "job memory limit failed for $Name pid=${ProcessId}: win32=$err"
        } else {
            Write-Host "memory limit $Name pid=${ProcessId} ${LimitMB}MB"
        }
    } catch {
        Write-Warning "job memory limit error for $Name pid=${ProcessId}: $($_.Exception.Message)"
    }
}

# OMP sessions export AI_ROUTER_CLI_HEDGE=2; children inherit it and every
# client turn would upload the body twice, doubling load/quota burn. The Rust
# stack runs one real request per attempt (hedge is opt-in only from a clean
# shell), so scrub ambient hedge switches before starting any daemon.
foreach ($name in @(
'AI_ROUTER_CLI_HEDGE', 'AROUTER_CLI_HEDGE',
'AI_ROUTER_CLI_HEDGE_FORCE', 'AROUTER_CLI_HEDGE_FORCE',
# Panel test hooks inherited from an OMP/QA shell: RR_PANEL_SHOT makes the
# live panel save one frame and quit, RR_PANEL_OFFSCREEN hides it, and
# RR_PANEL_EXIT_AFTER_MS closes it after a few seconds. The live stack must
# keep both embedded GUIs and the tray icon, so scrub them before spawning.
'RR_PANEL_SHOT', 'RR_PANEL_SHOT_FRAME', 'RR_PANEL_EXIT_AFTER_MS',
'RR_PANEL_OFFSCREEN', 'RR_PANEL_NO_TRAY'
)) {
Remove-Item -Path ("Env:" + $name) -ErrorAction SilentlyContinue
}
function Start-RouteWatcher {
    $run = (Get-ItemProperty -Path 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run' -Name 'RustRouterWatcher429' -ErrorAction SilentlyContinue).'RustRouterWatcher429'
    if (-not $run) { return }
    $scriptFile = Join-Path $PSScriptRoot 'route429_watcher.py'
    if (-not (Test-Path -LiteralPath $scriptFile)) { return }
    $existing = @(Get-CimInstance Win32_Process -Filter "Name='pythonw.exe' OR Name='python.exe'" -ErrorAction SilentlyContinue |
        Where-Object { [string]$_.CommandLine -like "*$scriptFile*" })
    if ($existing.Count -gt 0) { return }
    $pythonw = 'C:\Users\jotaro\AppData\Local\Programs\Python\Python312\pythonw.exe'
    if ($run -match '^\s*"([^"]+)"') { $pythonw = $Matches[1] } elseif ($run -match '^(\S+)') { $pythonw = $Matches[1] }
    if (Test-Path -LiteralPath $pythonw) {
        $watcherProc = Start-Process -FilePath $pythonw -ArgumentList @("`"$scriptFile`"") -WindowStyle Hidden `
            -RedirectStandardOutput (Join-Path $runtimeHome 'logs\route429-watcher.out.log') `
            -RedirectStandardError (Join-Path $runtimeHome 'logs\route429-watcher.err.log') -PassThru
        if ($watcherProc) { Set-RouterJobLimit -ProcessId $watcherProc.Id -LimitMB $script:WatcherMemoryMB -Name 'route429-watcher' -AllowBreakaway }
        Write-Host 'restarted route429 watcher'
    }
}
$repo = Split-Path $PSScriptRoot -Parent
$dist = Join-Path $repo 'dist'
$release = if ($env:RR_RELEASE_DIR) {
    $env:RR_RELEASE_DIR
} elseif (Test-Path (Join-Path $dist 'wrouter.exe')) {
    $dist
} elseif (Test-Path (Join-Path $repo 'target\release\wrouter.exe')) {
    Join-Path $repo 'target\release'
} else {
    $dist
}
$wrouter = Join-Path $release 'wrouter.exe'
$arouter = Join-Path $release 'arouter.exe'
$panel = Join-Path $release 'panel.exe'
$wpanel = Join-Path $release 'wpanel.exe'
$liveWarpConfig = if ($env:RR_HOME) { Join-Path $env:RR_HOME 'warp-router\config.yaml' } else { 'D:\rust-router\warp-router\config.yaml' }
$warpConfig = if (Test-Path -LiteralPath $liveWarpConfig) { $liveWarpConfig } else { Join-Path $env:LOCALAPPDATA 'warp-router\config.yaml' }
$aiConfig = Join-Path $env:LOCALAPPDATA 'ai-router\config.yaml'
$guardTasks = @(
    'ai-router-9001-watchdog',
    'pool-live-guard',
    'AiRouterAccountRefresh',
    'warp-router-e2e',
    'WarpPoolWatcher'
)

# Read the Go provider table without a YAML module: the live config is emitted
# by the admin UI with fixed indentation (providers at the section indent,
# provider fields one level deeper, list items another level). Only counts and
# model names are kept; key values are never returned.
function Get-ProviderKeyInfo([string]$Path) {
    $providers = [ordered]@{}
    if (-not (Test-Path -LiteralPath $Path)) { return $providers }
    $lines = [System.IO.File]::ReadAllLines($Path)
    $inProviders = $false
    $baseIndent = -1
    $current = $null
    $currentField = ''
    for ($i = 0; $i -lt $lines.Count; $i++) {
        $line = $lines[$i]
        if ($line -match '^\s*#' -or $line.Trim().Length -eq 0) { continue }
        if (-not $inProviders) {
            if ($line -match '^(\s*)providers:\s*(#.*)?$') {
                $inProviders = $true
                $baseIndent = $Matches[1].Length
            }
            continue
        }
        $indent = $line.Length - $line.TrimStart().Length
        if ($indent -le $baseIndent -and $line.TrimStart() -notmatch '^-') { break }
        if ($indent -eq ($baseIndent + 4) -and $line -match '^\s*(.+?):\s*(#.*)?$') {
            $name = $Matches[1].Trim().Trim("'").Trim('"')
            $current = [pscustomobject]@{
                Name = $name
                Enc = 0
                Plain = 0
                Models = @()
                KeysFile = ''
                Disabled = $false
                TransportMode = ''
                AuthMode = ''
                Gate = $false
            }
            $providers[$name] = $current
            $currentField = ''
            continue
        }
        if (-not $current) { continue }
        if ($indent -eq ($baseIndent + 8) -and $line -match '^\s*([A-Za-z0-9_]+):\s*(.*?)\s*$') {
            $currentField = $Matches[1]
            $value = $Matches[2]
            if ($value -match '^#') { $value = '' }
            switch ($currentField) {
                'api_keys' {
                    if ($value -match '^\[(.*)\]\s*$') {
                        $inner = $Matches[1].Trim()
                        if ($inner.Length -gt 0) {
                            foreach ($item in ($inner -split ',')) {
                                $v = $item.Trim().Trim("'").Trim('"')
                                if ($v.StartsWith('enc:v1:')) { $current.Enc = $current.Enc + 1 }
                                elseif ($v.Length -gt 0) { $current.Plain = $current.Plain + 1 }
                            }
                        }
                    }
                }
                'models' {
                    if ($value -match '^\[(.*)\]\s*$') {
                        $inner = $Matches[1].Trim()
                        if ($inner.Length -gt 0) {
                            $current.Models = @($inner -split ',' | ForEach-Object { $_.Trim().Trim("'").Trim('"') } | Where-Object { $_.Length -gt 0 })
                        }
                    }
                }
                'keys_file' {
                    $current.KeysFile = $value.Trim().Trim("'").Trim('"')
                }
                'disabled' {
                    $current.Disabled = ($value.Trim().Trim("'").Trim('"').ToLowerInvariant() -eq 'true')
                }
                'auth_mode' {
                    $current.AuthMode = $value.Trim().Trim("'").Trim('"')
                }
            }
            continue
        }
        if ($indent -eq ($baseIndent + 12) -and $line -match '^\s*mode:\s*(.*?)\s*$') {
            if ($currentField -eq 'transport') {
                $current.TransportMode = $Matches[1].Trim().Trim("'").Trim('"')
                $current.Gate = $current.TransportMode.ToLowerInvariant() -in @('gate', 'pool', 'warp', 'iprotate', 'cli', 'self_rotating')
            }
            continue
        }
        if ($indent -gt ($baseIndent + 8) -and $line -match '^\s*-\s*(.*?)\s*$') {
            $v = $Matches[1].Trim().Trim("'").Trim('"')
            if ($currentField -eq 'api_keys') {
                if ($v.StartsWith('enc:v1:')) { $current.Enc = $current.Enc + 1 }
                elseif ($v.Length -gt 0) { $current.Plain = $current.Plain + 1 }
            } elseif ($currentField -eq 'models') {
                if ($v.Length -gt 0) { $current.Models += $v }
            }
        }
    }
    return $providers
}

function Invoke-ArouterDump([string]$ArouterPath, [string]$ConfigPath, [string]$Key) {
    $psi = New-Object System.Diagnostics.ProcessStartInfo
    $psi.FileName = $ArouterPath
    $psi.Arguments = '--config "' + $ConfigPath + '" --dump-config'
    $psi.UseShellExecute = $false
    $psi.CreateNoWindow = $true
    $psi.RedirectStandardOutput = $true
    $psi.RedirectStandardError = $true
    if ($Key) { $psi.EnvironmentVariables['STORAGE_ENCRYPTION_KEY'] = $Key }
    else { [void]$psi.EnvironmentVariables.Remove('STORAGE_ENCRYPTION_KEY') }
    $process = [System.Diagnostics.Process]::Start($psi)
    $stdout = $process.StandardOutput.ReadToEndAsync()
    $stderr = $process.StandardError.ReadToEndAsync()
    if (-not $process.WaitForExit(30000)) {
        try { $process.Kill() } catch { }
        return [pscustomobject]@{ ExitCode = $null; Json = $null; Error = 'arouter --dump-config timed out after 30s' }
    }
    $outText = $stdout.Result
    $errText = $stderr.Result
    if ($process.ExitCode -ne 0) {
        $tail = $errText -replace 'enc:v1:[0-9a-fA-F:]+', 'enc:v1:<redacted>'
        $tail = @($tail -split "`r?`n" | Where-Object { $_.Trim().Length -gt 0 } | Select-Object -Last 1)
        return [pscustomobject]@{ ExitCode = $process.ExitCode; Json = $null; Error = "arouter --dump-config exited $($process.ExitCode): $tail" }
    }
    try { $json = $outText | ConvertFrom-Json }
    catch { return [pscustomobject]@{ ExitCode = $null; Json = $null; Error = "arouter --dump-config returned invalid JSON: $($_.Exception.Message)" } }
    return [pscustomobject]@{ ExitCode = 0; Json = $json; Error = $null }
}

# A provider with a non-empty model list actually depends on a key unless its
# transport is a pool/CLI gate (the pool supplies the credential). A dropped
# wildcard provider (`models: []`) is reported but is not a cutover blocker:
# the Go config never selected it by model name either.
function Get-EncryptionReport([string]$ConfigPath, [string]$ArouterPath) {
    $providers = Get-ProviderKeyInfo -Path $ConfigPath
    $encTotal = 0
    $plainTotal = 0
    foreach ($p in $providers.Values) {
        $encTotal += $p.Enc
        $plainTotal += $p.Plain
    }
    $report = [pscustomobject]@{
        Present = ($encTotal -gt 0)
        Providers = $providers.Count
        EncTotal = $encTotal
        PlainTotal = $plainTotal
        Decryptable = 0
        Dropped = 0
        DropProviders = 0
        KeyPresent = [bool]([Environment]::GetEnvironmentVariable('STORAGE_ENCRYPTION_KEY', 'User'))
        Blocked = @()
        DroppedWithModels = @()
        WildcardZeroKeys = @()
        Warnings = @()
        Error = $null
    }
    if (-not $report.Present) { return $report }
    if (-not (Test-Path -LiteralPath $ArouterPath)) {
        $report.Error = "arouter binary not found at $ArouterPath"
        return $report
    }
    $key = [Environment]::GetEnvironmentVariable('STORAGE_ENCRYPTION_KEY', 'User')
    $dump = Invoke-ArouterDump -ArouterPath $ArouterPath -ConfigPath $ConfigPath -Key $key
    if ($dump.Error) {
        $report.Error = $dump.Error
        return $report
    }
    $warnings = @($dump.Json.warnings)
    $report.Warnings = $warnings
    $dropByProvider = @{}
    $dropped = 0
    foreach ($warning in $warnings) {
        if ($warning -match '^provider (.+?): api key dropped:') {
            $name = $Matches[1]
            $dropped++
            if ($dropByProvider.ContainsKey($name)) { $dropByProvider[$name] = $dropByProvider[$name] + 1 }
            else { $dropByProvider[$name] = 1 }
        }
    }
    $report.Dropped = $dropped
    $report.DropProviders = $dropByProvider.Count
    $report.Decryptable = [Math]::Max(0, $encTotal - $dropped)
    if ($dropped -gt $encTotal) {
        $report.Error = "provider-key drop warnings ($dropped) exceed enc:v1 values ($encTotal)"
        return $report
    }
    $byName = @{}
    foreach ($p in @($dump.Json.providers)) { $byName[[string]$p.name] = $p }
    foreach ($name in $providers.Keys) {
        $p = $providers[$name]
        if ($p.Enc -le 0) { continue }
        $drop = 0
        if ($dropByProvider.ContainsKey($name)) { $drop = $dropByProvider[$name] }
        $after = 0
        if ($byName.ContainsKey($name)) { $after = [int]$byName[$name].keys }
        $models = @($p.Models)
        $hasModels = $models.Count -gt 0
        $keylessAuth = $p.AuthMode.ToLowerInvariant() -in @('none', 'public')
        $blocked = $hasModels -and -not $p.Gate -and -not $p.Disabled -and -not $keylessAuth -and $drop -gt 0 -and $after -eq 0
        $entry = [pscustomobject]@{
            Name = $name
            Models = $models
            Enc = $p.Enc
            Dropped = $drop
            KeysAfter = $after
            Transport = $p.TransportMode
            AuthMode = $p.AuthMode
            Blocked = $blocked
        }
        if ($hasModels -and $drop -gt 0) { $report.DroppedWithModels += $entry }
        if ($blocked) { $report.Blocked += $entry }
        if (-not $hasModels -and $drop -gt 0 -and $after -eq 0) { $report.WildcardZeroKeys += $entry }
    }
    return $report
}

function Get-ListenerMap {
    $map = @{}
    # `netstat -p tcp` can omit a live listener on this host (observed: the
    # 127.0.0.1:9001 LISTENING row was absent while Get-NetTCPConnection
    # reported State=Listen); the unfiltered table usually has it, but the
    # live 9001 row itself flaps. This map reports current bindings only;
    # Get-LiveStackProcesses is the authoritative busy signal for cutover.
    # Treat any local TCP row as evidence that the port is held, and prefer
    # the LISTENING row's owning process when both exist. TIME_WAIT rows have
    # owner 0 and must not make a port look occupied.
    $rows = & netstat -ano 2>$null
    foreach ($line in $rows) {
        if ($line -match '^\s*TCP\s+\S+:(\d+)\s+\S+:(\d+)\s+(\S+)\s+(\d+)\s*$') {
            $port = [int]$Matches[1]
            $remotePort = [int]$Matches[2]
            $state = $Matches[3]
            $owner = [int]$Matches[4]
            if ($owner -le 0) { continue }
            if (-not $map.ContainsKey($port)) { $map[$port] = $owner }
            if ($state -eq 'LISTENING' -and $remotePort -eq 0) { $map[$port] = $owner }
        }
    }
    if ($map.Count -eq 0) {
        foreach ($connection in @(Get-NetTCPConnection -LocalPort 8787, 9001, 9002, 1080, 8118 -ErrorAction SilentlyContinue)) {
            if ($connection.RemotePort -eq 0 -or "$($connection.State)" -eq 'Listen') {
                $map[[int]$connection.LocalPort] = [int]$connection.OwningProcess
            }
        }
    }
    return $map
}

function Get-ListenerLabel([int]$ProcessId) {
    if ($ProcessId -le 0) { return "pid=$ProcessId" }
    $process = Get-Process -Id $ProcessId -ErrorAction SilentlyContinue
    if ($process) { return ("{0}({1})" -f $process.ProcessName, $ProcessId) }
    return "pid=$ProcessId"
}

function Get-LiveStackProcesses {
    # The live Go daemons keep running while their listeners flap. Match only
    # the installed binaries, never the Rust stand processes under D:\OMP_TMP.
    $liveWarp = Join-Path $env:LOCALAPPDATA 'warp-router\warp-router.exe'
    $liveAi = Join-Path $env:LOCALAPPDATA 'ai-router\ai-router.exe'
    $processes = Get-CimInstance Win32_Process -Filter "Name='ai-router.exe' OR Name='warp-router.exe'" -ErrorAction SilentlyContinue
    return @($processes | Where-Object { $_.ExecutablePath -in @($liveWarp, $liveAi) } | ForEach-Object {
        [pscustomobject]@{
            ProcessId = [int]$_.ProcessId
            Name = [string]$_.Name
            CommandLine = [string]$_.CommandLine
        }
    })
}

if ($PreflightOnly) {
    Write-Host 'rust-router preflight (read-only)'
    $errors = @()
    $warnings = @()

    if (Test-Path -LiteralPath $aiConfig) {
        Write-Host "preflight[config]: ai-router=$aiConfig"
    } else {
        $errors += "missing ai-router config $aiConfig"
    }
    if (Test-Path -LiteralPath $warpConfig) {
        Write-Host "preflight[config]: warp-router=$warpConfig"
    } else {
        $errors += "missing warp-router config $warpConfig"
    }

    $binaryBits = @()
    if (Test-Path -LiteralPath $arouter) { $binaryBits += "arouter=OK" } else { $binaryBits += "arouter=MISSING"; $errors += "missing $arouter" }
    if (Test-Path -LiteralPath $wrouter) { $binaryBits += "wrouter=OK" } else { $binaryBits += "wrouter=MISSING"; $errors += "missing $wrouter" }
    if (Test-Path -LiteralPath $panel) { $binaryBits += "panel=OK" } else { $binaryBits += "panel=missing(optional)" }
    Write-Host ("preflight[binaries]: {0}  release={1}" -f ($binaryBits -join ' '), $release)

    if ((Test-Path -LiteralPath $aiConfig) -and -not (Select-String -Path $aiConfig -Pattern '^admin_token:\s*(\S+)' -Quiet -ErrorAction SilentlyContinue)) {
        $errors += "ai-router config has no admin_token"
    }
    if ((Test-Path -LiteralPath $warpConfig) -and -not (Select-String -Path $warpConfig -Pattern '^\s*auth_token:\s*(\S+)' -Quiet -ErrorAction SilentlyContinue)) {
        $errors += "warp-router config has no auth_token"
    }

    $accountBits = 'missing'
    try {
        $accounts = Join-Path $env:LOCALAPPDATA 'warp-router\data\accounts'
        if (-not (Test-Path -LiteralPath $accounts)) {
            $errors += "missing WARP accounts directory $accounts"
        } else {
            $allIdentityFiles = @(Get-ChildItem -LiteralPath $accounts -Recurse -Filter conf.json -File -ErrorAction SilentlyContinue)
            # .spent/.dead/.broken-* are archive folders; warp-router only loads
            # the active top-level UUID identities.
            $identityFiles = @($allIdentityFiles | Where-Object { $_.FullName -notmatch '[\\/]\.[^\\/]+[\\/]' })
            if ($identityFiles.Count -eq 0) {
                $errors += "WARP accounts directory has no conf.json identities: $accounts"
                $accountBits = "0 identities at $accounts"
            } else {
                $accountBits = "$($identityFiles.Count) active identities at $accounts"
            }
        }
    } catch {
        $errors += "could not read WARP accounts: $($_.Exception.Message)"
    }
    Write-Host "preflight[accounts]: $accountBits"

    $liveProcesses = @()
    try { $liveProcesses = @(Get-LiveStackProcesses) } catch { $warnings += "could not read live stack processes: $($_.Exception.Message)" }
    $liveAiProcesses = @($liveProcesses | Where-Object { $_.Name -eq 'ai-router.exe' })
    $liveWarpProcesses = @($liveProcesses | Where-Object { $_.Name -eq 'warp-router.exe' })
    $liveWarpMain = @($liveWarpProcesses | Where-Object { $_.CommandLine -notmatch '\-pool-backend' })
    if ($liveProcesses.Count -gt 0) {
        $liveBits = @()
        if ($liveAiProcesses.Count -gt 0) { $liveBits += ("ai-router pid={0}" -f ($liveAiProcesses.ProcessId -join ',')) }
        if ($liveWarpProcesses.Count -gt 0) {
            $mainText = if ($liveWarpMain.Count -gt 0) { ($liveWarpMain.ProcessId -join ',') } else { 'n/a' }
            $liveBits += ("warp-router processes={0} main={1}" -f $liveWarpProcesses.Count, $mainText)
        }
        Write-Host ("preflight[live]: " + ($liveBits -join '; '))
    }

    $listenerMap = @{}
    try { $listenerMap = Get-ListenerMap } catch { $warnings += "could not read listeners: $($_.Exception.Message)" }
    $livePorts = @(8787, 9001, 9002, 1080, 8118)
    $warpOwnerPid = if ($liveWarpMain.Count -gt 0) { $liveWarpMain[0].ProcessId } elseif ($liveWarpProcesses.Count -gt 0) { $liveWarpProcesses[0].ProcessId } else { 0 }
    $portBits = foreach ($port in $livePorts) {
        if ($listenerMap.ContainsKey($port)) {
            "{0}={1}" -f $port, (Get-ListenerLabel $listenerMap[$port])
        } elseif (($port -in @(9001, 9002)) -and $liveAiProcesses.Count -gt 0) {
            "{0}=live-process(ai-router:{1})" -f $port, $liveAiProcesses[0].ProcessId
        } elseif (($port -in @(8787, 1080, 8118)) -and $warpOwnerPid -gt 0) {
            "{0}=live-process(warp-router:{1})" -f $port, $warpOwnerPid
        } else {
            "{0}=free" -f $port
        }
    }
    Write-Host ("preflight[ports]: " + ($portBits -join ' '))
    $missingLiveListeners = @($livePorts | Where-Object { -not $listenerMap.ContainsKey($_) })
    if ($liveProcesses.Count -gt 0 -and $missingLiveListeners.Count -gt 0) {
        Write-Host ("preflight[live]: listener flap: no current listener on {0}; live process(es) are still running" -f ($missingLiveListeners -join ', '))
    }
    $expectedOwners = @{
        8787 = @('warp-router')
        9001 = @('ai-router')
        9002 = @('ai-router')
        1080 = @('warp-router', 'mihomo')
        8118 = @('warp-router', 'mihomo')
    }
    $liveUp = ($liveProcesses.Count -gt 0)
    $rustUp = $false
    foreach ($port in $expectedOwners.Keys) {
        if (-not $listenerMap.ContainsKey($port)) { continue }
        $processId = $listenerMap[$port]
        $process = Get-Process -Id $processId -ErrorAction SilentlyContinue
        $processName = if ($process) { $process.ProcessName.ToLowerInvariant() } else { '' }
        if ($processName -in @('arouter', 'wrouter')) { $rustUp = $true; continue }
        if ($processName -notin $expectedOwners[$port]) {
            $errors += "live port $port is held by unexpected process $processName (pid $processId)"
        } else {
            $liveUp = $true
        }
    }
    if ($liveUp) { Write-Host 'preflight[ports]: live Go stack is running (listener may flap); cutover still needs -StopLegacy -TakeOver' }
    if ($rustUp) { Write-Host 'preflight[ports]: a Rust stack is already listening; -Restart replaces it' }
    $testPortBits = foreach ($port in @(19051, 19052)) {
        if ($listenerMap.ContainsKey($port)) {
            $warnings += "test port $port is already in use ($(Get-ListenerLabel $listenerMap[$port]))"
            "{0}=busy" -f $port
        } else { "{0}=free" -f $port }
    }
    Write-Host ("preflight[ports]: test " + ($testPortBits -join ' '))

    $activeGuards = @()
    foreach ($name in $guardTasks) {
        try {
            $task = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
            if ($task -and $task.State -ne 'Disabled') { $activeGuards += ("{0}({1})" -f $name, $task.State) }
        } catch {
            $warnings += "could not read scheduled task ${name}: $($_.Exception.Message)"
        }
    }
    $runKey = 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run'
    $runAi = $null
    $runRust = $null
    try {
        $runAi = (Get-ItemProperty -Path $runKey -Name 'ai-router' -ErrorAction SilentlyContinue).'ai-router'
        $runRust = (Get-ItemProperty -Path $runKey -Name 'rust-router-stack' -ErrorAction SilentlyContinue).'rust-router-stack'
    } catch {
        $warnings += "could not read HKCU Run: $($_.Exception.Message)"
    }
    Write-Host ("preflight[guards]: enabled=[{0}] run_keys=ai-router:{1} rust-router-stack:{2}" -f ($activeGuards -join ', '), ($(if ($runAi) { 'present' } else { 'absent' })), ($(if ($runRust) { 'present' } else { 'absent' })))
    $guardArmed = ($activeGuards.Count -gt 0) -or [bool]$runAi
    if (-not $liveUp -and $guardArmed) {
        Write-Host 'preflight[live]: no live process/listener, but guard tasks or HKCU Run can restart it; cutover still needs -StopLegacy -TakeOver'
    }
    if ($StopLegacy -and $activeGuards.Count -gt 0 -and -not $TakeOver) {
        $errors += "interfering guard tasks are enabled: $($activeGuards -join ', '); -StopLegacy needs -TakeOver"
    } elseif ($StopLegacy -and $activeGuards.Count -gt 0 -and $TakeOver) {
        Write-Host "preflight[guards]: -StopLegacy -TakeOver would disable $($activeGuards.Count) guard task(s) and record them for rollback (not done in preflight)"
    }

    if (Test-Path -LiteralPath $aiConfig) {
        try {
            $encryption = Get-EncryptionReport -ConfigPath $aiConfig -ArouterPath $arouter
            if ($encryption.Error) {
                $errors += "encryption: $($encryption.Error)"
            } else {
                Write-Host ("preflight[encryption]: providers={0} enc_keys={1} decryptable={2} dropped={3} drop_providers={4} key={5}" -f $encryption.Providers, $encryption.EncTotal, $encryption.Decryptable, $encryption.Dropped, $encryption.DropProviders, ($(if ($encryption.KeyPresent) { 'present' } else { 'missing' })))
                if ($encryption.Present) {
                    $droppedWithModels = @($encryption.DroppedWithModels)
                    if ($droppedWithModels.Count -eq 0) {
                        Write-Host 'preflight[encryption]: dropped providers with non-empty models: none'
                    } else {
                        foreach ($p in $droppedWithModels) {
                            Write-Host ("preflight[encryption]: dropped with models: {0} models=[{1}] enc={2} dropped={3} keys_after={4} transport={5} auth={6} blocked={7}" -f $p.Name, ($p.Models -join ', '), $p.Enc, $p.Dropped, $p.KeysAfter, ($(if ($p.Transport) { $p.Transport } else { 'direct' })), ($(if ($p.AuthMode) { $p.AuthMode } else { 'default' })), $p.Blocked)
                        }
                    }
                    Write-Host ("preflight[encryption]: wildcard providers (models: []) with 0 usable keys after drops: {0}" -f @($encryption.WildcardZeroKeys).Count)
                    if (-not $encryption.KeyPresent) {
                        $warnings += "STORAGE_ENCRYPTION_KEY is missing from the User environment; all $($encryption.EncTotal) enc:v1 keys will be dropped"
                    }
                    foreach ($p in @($encryption.Blocked)) {
                        $errors += "provider $($p.Name) advertises models [$($p.Models -join ', ')] but has no usable key after $($p.Dropped) encrypted key(s) were dropped"
                    }
                } else {
                    Write-Host 'preflight[encryption]: no enc:v1 keys in the live ai-router config'
                }
                Write-Host ("preflight[encryption]: config warnings={0} (api-key drops={1})" -f @($encryption.Warnings).Count, $encryption.Dropped)
            }
        } catch {
            $errors += "encryption check failed: $($_.Exception.Message)"
        }
    }

    foreach ($warning in $warnings) { Write-Host "preflight: warning: $warning" }
    if ($errors.Count -gt 0) {
        foreach ($errorText in $errors) { Write-Host "preflight: FAIL: $errorText" }
        Write-Host 'preflight: FAIL'
        exit 1
    }
    Write-Host 'preflight: PASS (read-only: no process stopped, no listener bound, no guard task changed)'
    exit 0
}

foreach ($exe in @($wrouter, $arouter)) {
    if (-not (Test-Path $exe)) { throw "missing $exe (build: cargo build --release -p wrouter -p arouter -p panel)" }
}
if (-not (Test-Path $warpConfig)) { throw "missing $warpConfig" }
if (-not (Test-Path $aiConfig)) { throw "missing $aiConfig" }

# Runtime state/logs go to D: by default: C: is kept nearly full on this
# workstation and a failed copy must never take the daemons down.
$runtimeHome = if ($env:RR_HOME) { $env:RR_HOME } else { 'D:\rust-router' }
$warpRoot = Join-Path $runtimeHome 'warp-router'
$aiRoot = Join-Path $runtimeHome 'ai-router'
$warpState = Join-Path $warpRoot 'state'
$aiState = Join-Path $aiRoot 'state'
$logs = Join-Path $runtimeHome 'logs'
New-Item -ItemType Directory -Force -Path $warpState, $aiState, $logs | Out-Null

# The live WARP identities stay in the Go data dir. Only read them; the Rust
# daemon never writes account files.
$accounts = Join-Path $env:LOCALAPPDATA 'warp-router\data\accounts'
$runtimeWarp = Join-Path $warpRoot 'config.yaml'
if ([IO.Path]::GetFullPath($warpConfig) -ne [IO.Path]::GetFullPath($runtimeWarp)) {
    Copy-Item -Force $warpConfig $runtimeWarp
}
$warpText = Get-Content -LiteralPath $runtimeWarp -Raw
$warpChanged = $false
if ($warpText -notmatch '(?m)^driver:') {
    $warpText = $warpText.TrimEnd() + "`ndriver: warp`n"
    $warpChanged = $true
}
if ($warpText -notmatch '(?m)^accounts_dir:') {
    $warpText = $warpText.TrimEnd() + "`naccounts_dir: '$($accounts -replace '\\', '/')'`n"
    $warpChanged = $true
}
# Native MASQUE: wrouter reads the mihomo-style fleet YAML in-process (no
# mihomo.exe). Wire the repo fleet file when the config has no masque_file.
$masqueFile = Join-Path $repo 'deploy\mihomo-masque-fleet.yaml'
if ((Test-Path -LiteralPath $masqueFile) -and ($warpText -notmatch '(?m)^\s+masque_file:')) {
    if ($warpText -notmatch '(?m)^pool:\s*\r?$') {
        throw "cannot wire masque_file: pool: section not found in $runtimeWarp"
    }
    $masqueLine = "  masque_file: '" + ($masqueFile -replace '\\', '/') + "'"
    $warpText = [regex]::Replace($warpText, '(?m)^(pool:\s*\r?)$', '${1}' + "`n" + $masqueLine, 1)
    $warpChanged = $true
}
if ($warpChanged) {
    [IO.File]::WriteAllText($runtimeWarp, $warpText, (New-Object System.Text.UTF8Encoding($false)))
}

function Get-Token([string]$path, [string]$pattern) {
    $m = Select-String -Path $path -Pattern $pattern | Select-Object -First 1
    if (-not $m) { throw "token not found in $path" }
    return $m.Matches[0].Groups[1].Value.Trim()
}
$poolToken = Get-Token $warpConfig '^\s*auth_token:\s*(\S+)'
$adminToken = Get-Token $aiConfig '^admin_token:\s*(\S+)'

# The Go ai-router stores provider keys as `enc:v1:...`. Those blobs are only
# readable with the same STORAGE_ENCRYPTION_KEY that wrote them; the Rust
# daemon drops an undecryptable key with an explicit warning rather than
# sending ciphertext upstream. Refuse the start only when the drop actually
# leaves a provider that advertises models with no key at all; otherwise
# continue and report exactly what was lost.
$encryption = Get-EncryptionReport -ConfigPath $aiConfig -ArouterPath $arouter
if ($encryption.Error) {
    throw "cannot validate enc:v1 provider keys: $($encryption.Error)"
}
if ($encryption.Present) {
    $blockedProviders = @($encryption.Blocked)
    if ($blockedProviders.Count -gt 0) {
        $names = ($blockedProviders | ForEach-Object { "$($_.Name) [$($_.Models -join ', ')]" }) -join ', '
        throw "enc:v1 provider keys are undecryptable and providers with models have no key left: $names; set the User STORAGE_ENCRYPTION_KEY to the key that wrote the config"
    }
    Write-Warning ("enc:v1 provider keys: {0} total, {1} decryptable, {2} dropped across {3} providers; no provider with non-empty models is left without a key" -f $encryption.EncTotal, $encryption.Decryptable, $encryption.Dropped, $encryption.DropProviders)
    foreach ($p in @($encryption.DroppedWithModels)) {
        Write-Warning ("provider {0}: {1} encrypted key(s) dropped, {2} usable key(s) remain; models: {3}" -f $p.Name, $p.Dropped, $p.KeysAfter, ($p.Models -join ', '))
    }
    $wildcardLost = @($encryption.WildcardZeroKeys)
    if ($wildcardLost.Count -gt 0) {
        Write-Warning ("{0} providers with empty models (wildcard '*') lost all encrypted keys and now have no credentials" -f $wildcardLost.Count)
    }
}

if ($StopLegacy) {
    # These per-user guards keep the Go daemons alive or recycle the Go pool on
    # a timer. They are useful for the old stack and hostile to a cutover: the
    # 5-minute pool guard rotates whatever answers on :8787, and the 30-minute
    # router guard starts the Go binary when :9001 is down. Refuse to fight
    # them silently; -TakeOver records and neutralizes them for rollback.
    $activeGuards = @()
    foreach ($name in $guardTasks) {
        $task = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
        if ($task -and $task.State -ne 'Disabled') { $activeGuards += $name }
    }
    $takeoverFile = Join-Path $runtimeHome 'takeover.json'
    if ($activeGuards.Count -gt 0 -and -not $TakeOver) {
        throw "interfering guard tasks are enabled: $($activeGuards -join ', '); rerun with -StopLegacy -TakeOver (they are disabled and recorded for rollback)"
    }
    if ($TakeOver) {
        $record = @{ tasks = @(); run = @{}; kill_switches = @() }
        if (Test-Path -LiteralPath $takeoverFile) {
            try {
                $old = Get-Content -Raw -LiteralPath $takeoverFile | ConvertFrom-Json
                if ($old.tasks) { $record.tasks = @($old.tasks) }
                if ($old.kill_switches) { $record.kill_switches = @($old.kill_switches) }
                if ($old.run) {
                    foreach ($prop in $old.run.PSObject.Properties) {
                        $record.run[$prop.Name] = [string]$prop.Value
                    }
                }
            } catch {
                Write-Warning "could not read existing takeover record: $($_.Exception.Message)"
            }
        }
        foreach ($name in $guardTasks) {
            $task = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
            if (-not $task) { continue }
            if (-not ($record.tasks | Where-Object { $_.name -eq $name })) {
                $record.tasks += @{ name = $name; state = [string]$task.State }
            }
            if ($task.State -eq 'Disabled') { continue }
            Write-Host "disabling guard task $name (state $($task.State))"
            if (-not $WhatIf) {
                if ($task.State -eq 'Running') {
                    Stop-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
                }
                try {
                    Disable-ScheduledTask -TaskName $name -ErrorAction Stop | Out-Null
                } catch {
                    Write-Warning "could not disable $name (kill switch will be used): $($_.Exception.Message)"
                }
            }
        }
        $killSwitches = @(
            'C:\tmp\pool_live_guard.off',
            'D:\Temp\watchdog\STOP'
        )
        foreach ($path in $killSwitches) {
            $record.kill_switches += $path
            Write-Host "arming kill switch $path"
            if (-not $WhatIf) {
                $parent = Split-Path -Parent $path
                if ($parent -and -not (Test-Path $parent)) { New-Item -ItemType Directory -Force -Path $parent | Out-Null }
                New-Item -ItemType File -Force -Path $path | Out-Null
            }
        }
        $runKey = 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run'
        $oldRun = (Get-ItemProperty -Path $runKey -Name 'ai-router' -ErrorAction SilentlyContinue).'ai-router'
        if ($oldRun) {
            if (-not $record.run.ContainsKey('ai-router')) {
                $record.run['ai-router'] = [string]$oldRun
            }
            Write-Host 'removing Go ai-router user autostart (recorded for rollback)'
            if (-not $WhatIf) { Remove-ItemProperty -Path $runKey -Name 'ai-router' -ErrorAction SilentlyContinue }
        }
        $scriptPath = Join-Path $PSScriptRoot 'start-rust-stack.ps1'
        $hidden = Join-Path $PSScriptRoot 'run_hidden.vbs'
        if (-not (Test-Path -LiteralPath $hidden)) { throw "missing $hidden" }
        $rustRun = "wscript.exe //B //Nologo `"$hidden`" `"powershell.exe -NoProfile -ExecutionPolicy Bypass -File $scriptPath -NoPanel`""
        $record.run['rust-router-stack'] = $rustRun
        Write-Host 'registering Rust stack user autostart'
        if (-not $WhatIf) { Set-ItemProperty -Path $runKey -Name 'rust-router-stack' -Value $rustRun -Type String }
        if (-not $WhatIf) {
            $record | ConvertTo-Json -Depth 5 | Set-Content -Path $takeoverFile -Encoding UTF8
        }
    }
}

if ($StopLegacy) {
    # Cutover only: stop the live Go daemons (including warp-router's child
    # pool-backend processes) so :8787/:9001 are free. Restrict the stop to the
    # live install paths; test binaries from this repository are untouched.
    $liveWarp = Join-Path $env:LOCALAPPDATA 'warp-router\warp-router.exe'
    $liveAi = Join-Path $env:LOCALAPPDATA 'ai-router\ai-router.exe'
    $legacy = Get-CimInstance Win32_Process |
        Where-Object { $_.ExecutablePath -in @($liveWarp, $liveAi) }
    foreach ($p in $legacy) {
        Write-Host "stopping legacy $($p.Name) pid=$($p.ProcessId)"
        if (-not $WhatIf) { Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue }
    }
    Start-Sleep -Seconds 1
}

if ($WhatIf) {
    if ($Restart) { Write-Host 'would stop the running Rust stack after preflight, then start it again' }
    Write-Host "would start $wrouter --config $runtimeWarp --data-root $warpState --allow-live-ports"
    Write-Host "would start $arouter --config $aiConfig --listen 127.0.0.1:9001 --ui-listen 127.0.0.1:9002 --data-root $aiState --pool-url http://127.0.0.1:8787"
    return
}

$launcherMutex = [System.Threading.Mutex]::new($false, 'Local\RustRouterStackLauncher')
$launcherOwned = $false
try {
    $launcherOwned = $launcherMutex.WaitOne(0)
} catch [System.Threading.AbandonedMutexException] {
    $launcherOwned = $true
}
if (-not $launcherOwned) {
    $launcherMutex.Dispose()
    throw 'another start-rust-stack.ps1 run is already in progress'
}
try {

if (-not $StopLegacy) {
    $liveProcesses = @(Get-LiveStackProcesses)
    if ($liveProcesses.Count -gt 0) {
        $aiPids = @($liveProcesses | Where-Object { $_.Name -eq 'ai-router.exe' } | Select-Object -ExpandProperty ProcessId)
        $warpMainPids = @($liveProcesses | Where-Object { $_.Name -eq 'warp-router.exe' -and $_.CommandLine -notmatch '\-pool-backend' } | Select-Object -ExpandProperty ProcessId)
        $workerCount = $liveProcesses.Count - $aiPids.Count - $warpMainPids.Count
        $parts = @()
        if ($aiPids.Count -gt 0) { $parts += "ai-router=$($aiPids -join ',')" }
        if ($warpMainPids.Count -gt 0) { $parts += "warp-router=$($warpMainPids -join ',')" }
        if ($workerCount -gt 0) { $parts += "pool workers=$workerCount" }
        throw "live Go stack process(es) running ($($parts -join '; ')); rerun with -StopLegacy -TakeOver for cutover"
    }
    $activeGuards = @()
    foreach ($name in $guardTasks) {
        $task = Get-ScheduledTask -TaskName $name -ErrorAction SilentlyContinue
        if ($task -and $task.State -ne 'Disabled') { $activeGuards += $name }
    }
    $runAi = (Get-ItemProperty -Path 'HKCU:\Software\Microsoft\Windows\CurrentVersion\Run' -Name 'ai-router' -ErrorAction SilentlyContinue).'ai-router'
    if ($activeGuards.Count -gt 0) {
        throw "interfering guard tasks are enabled: $($activeGuards -join ', '); rerun with -StopLegacy -TakeOver"
    }
    if ($runAi) {
        throw "HKCU Run still starts ai-router; rerun with -StopLegacy -TakeOver"
    }
}

if ($Restart) {
    Write-Host 'preflight passed: stopping the running Rust stack before deploy'
    & (Join-Path $PSScriptRoot 'stop-rust-stack.ps1')
    Start-Sleep -Milliseconds 500
}

 # No external mihomo process: native MASQUE lanes run inside wrouter.
 
# Wait briefly for stopped processes to release :8787/:9001/:9002/:1080/:8118.
for ($i = 0; $i -lt 40; $i++) {
    $listenerMap = Get-ListenerMap
    $busy = @(8787, 9001, 9002, 1080, 8118 | Where-Object { $listenerMap.ContainsKey($_) })
    if ($busy.Count -eq 0) { break }
    if ($i -eq 0) {
        Write-Host ("waiting for ports to free: {0}" -f (($busy | ForEach-Object { "{0}={1}" -f $_, (Get-ListenerLabel $listenerMap[$_]) }) -join ', '))
    }
    Start-Sleep -Milliseconds 250
}
$listenerMap = Get-ListenerMap
$busyPorts = @(8787, 9001, 9002, 1080, 8118 | Where-Object { $listenerMap.ContainsKey($_) } | ForEach-Object {
    "{0}={1}" -f $_, (Get-ListenerLabel $listenerMap[$_])
})
if ($busyPorts.Count -gt 0) {
    throw "port already in use: $($busyPorts -join ', '); rerun with -StopLegacy for cutover"
}

$wrouterProc = $null
$arouterProc = $null
try {
$env:STORAGE_ENCRYPTION_KEY = [Environment]::GetEnvironmentVariable('STORAGE_ENCRYPTION_KEY', 'User')
$env:WROUTER_ALLOW_LIVE_PORTS = '1'

$wrouterArgs = @('--config', $runtimeWarp, '--data-root', $warpState, '--allow-live-ports')
if (-not $NoPanel) { $wrouterArgs += '--gui' }
$wrouterProc = Start-Process -FilePath $wrouter -WindowStyle Hidden `
    -RedirectStandardOutput (Join-Path $logs 'wrouter.out.log') `
    -RedirectStandardError (Join-Path $logs 'wrouter.err.log') `
    -ArgumentList $wrouterArgs -PassThru
if ($wrouterProc) { Set-RouterJobLimit -ProcessId $wrouterProc.Id -LimitMB $script:WrouterMemoryMB -Name 'wrouter' }

$ready = $false
for ($i = 0; $i -lt 60; $i++) {
    Start-Sleep -Milliseconds 500
    try {
        $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 2 -Headers @{ Authorization = "Bearer $poolToken" } http://127.0.0.1:8787/api/v1/health
        if ($r.StatusCode -eq 200) { $ready = $true; break }
    } catch { }
}
if (-not $ready) { throw "wrouter did not become ready; see $logs\wrouter.err.log" }

# The API binds before the lane fleet finishes probing (a full external fleet
# takes tens of seconds). Starting the gateway against a pool of `starting`
# lanes turns the first user turns into 503/429, so wait for the initial sweep
# to finish, bounded: a slow or partially dead fleet must not block the stack.
$poolSettled = $false
# A full static/MASQUE sweep can take minutes; the gateway only needs a few
# serving lanes to be useful and the pool keeps filling in the background.
for ($i = 0; $i -lt 35; $i++) {
    try {
        $pool = Invoke-RestMethod -TimeoutSec 3 -Headers @{ Authorization = "Bearer $poolToken" } http://127.0.0.1:8787/api/v1/pool/health
        $upLanes = [int]$pool.up
        if ($upLanes -ge 8) { $poolSettled = $true; break }
    } catch { }
    Start-Sleep -Milliseconds 500
}
if (-not $poolSettled) { Write-Warning "pool still warming after 35s; starting the gateway anyway" }

# A watchdog from another session may respawn the Go ai-router during the pool
# warm-up and steal :9001. Clear any legacy instance right before the gateway
# binds, otherwise arouter dies with WSAEADDRINUSE and the cutover rolls back.
$liveAiPath = Join-Path $env:LOCALAPPDATA 'ai-router\ai-router.exe'
$legacyAgain = @(
    if (Test-Path -LiteralPath $liveAiPath) {
        Get-CimInstance Win32_Process -Filter "Name='ai-router.exe'" -ErrorAction SilentlyContinue |
            Where-Object { $_.ExecutablePath -eq $liveAiPath }
    }
)
foreach ($p in $legacyAgain) {
    Write-Host "stopping respawned legacy ai-router pid=$($p.ProcessId)"
    Stop-Process -Id $p.ProcessId -Force -ErrorAction SilentlyContinue
}
if ($legacyAgain) { Start-Sleep -Milliseconds 500 }

$env:AROUTER_ALLOW_LIVE_PORTS = '1'
$env:AROUTER_UI_TOKEN = $adminToken
$env:AROUTER_ADMIN_TOKEN = $adminToken
# Secrets travel by environment, not argv: Win32_Process command lines are
# world-readable to every local process.
$env:AROUTER_POOL_TOKEN = $poolToken
$arouterArgs = @(
    '--config', $aiConfig,
    '--listen', '127.0.0.1:9001',
    '--ui-listen', '127.0.0.1:9002',
    '--data-root', $aiState,
    '--pool-url', 'http://127.0.0.1:8787',
    '--pool-api', 'v2',
    '--no-mock'
)
if (-not $NoPanel) {
    $arouterArgs += @('--gui', '--stack-script', (Join-Path $repo 'scripts\start-rust-stack.ps1'))
}
$arouterProc = Start-Process -FilePath $arouter -WindowStyle Hidden `
    -RedirectStandardOutput (Join-Path $logs 'arouter.out.log') `
    -RedirectStandardError (Join-Path $logs 'arouter.err.log') `
    -ArgumentList $arouterArgs -PassThru
if ($arouterProc) { Set-RouterJobLimit -ProcessId $arouterProc.Id -LimitMB $script:ArouterMemoryMB -Name 'arouter' }

$gatewayReady = $false
for ($i = 0; $i -lt 60; $i++) {
    Start-Sleep -Milliseconds 500
    try {
        $r = Invoke-WebRequest -UseBasicParsing -TimeoutSec 2 -Headers @{ Authorization = "Bearer $adminToken" } http://127.0.0.1:9002/api/v1/ui/snapshot
        if ($r.StatusCode -eq 200) { $gatewayReady = $true; break }
    } catch { }
}
if (-not $gatewayReady) { throw "gateway UI did not become ready; see $logs\arouter.err.log" }

 Write-Host "rust stack up: wrouter :8787 (GUI embedded)  gateway :9001 + UI :9002 (GUI embedded)  logs $logs"
Start-RouteWatcher
} catch {
    # A half-started stack must not leave one daemon serving/binding while the
    # launcher reports failure: the next run would then hit a busy port and the
    # orphan would keep consuming a lane budget.
    foreach ($proc in @($arouterProc, $wrouterProc)) {
        if ($proc) {
            try {
                if (-not $proc.HasExited) {
                    Stop-Process -Id $proc.Id -Force -ErrorAction SilentlyContinue
                }
            } catch { }
        }
    }
    throw
}
} finally {
    if ($launcherOwned) {
        try { [void]$launcherMutex.ReleaseMutex() } catch { }
    }
    $launcherMutex.Dispose()
}
