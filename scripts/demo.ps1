# Throwaway demo cluster for Windows: coordinator + 3 workers, some jobs, cleanup.
# Usage (from the project folder):  powershell -ExecutionPolicy Bypass -File scripts\demo.ps1
param([string]$Bin = ".\target\release\symbion.exe")
$ErrorActionPreference = "Stop"
if (-not (Test-Path $Bin)) { throw "Build first: cargo build --release (looked for $Bin)" }
$Bin = (Resolve-Path $Bin).Path

$root = Join-Path $env:TEMP "symbion-demo"
if (Test-Path $root) { Remove-Item -Recurse -Force $root }
New-Item -ItemType Directory $root | Out-Null
$env:LOCALAPPDATA = Join-Path $root "data"      # keeps the demo away from your real Symbion files
$env:SYMBION_COORDINATOR = "127.0.0.1:7788"
$env:RUST_LOG = "warn"
$procs = @()

function Say($t) { Write-Host "`n== $t" -ForegroundColor Cyan }

try {
    Say "Starting the coordinator"
    $log = Join-Path $root "coord.log"
    $procs += Start-Process $Bin -ArgumentList "coordinator","start","--listen","127.0.0.1:7788" `
        -RedirectStandardOutput $log -RedirectStandardError (Join-Path $root "coord.err") -PassThru -WindowStyle Hidden
    $code = $null
    for ($i = 0; $i -lt 20 -and -not $code; $i++) {
        Start-Sleep -Milliseconds 500
        if (Test-Path $log) {
            $m = Select-String -Path $log -Pattern 'SYM1\.[A-Za-z0-9_.-]+' | Select-Object -First 1
            if ($m) { $code = $m.Matches[0].Value }
        }
    }
    if (-not $code) { throw "the coordinator did not start; see $log" }

    Say "Three workers join with the join code"
    foreach ($i in 1..3) {
        $procs += Start-Process $Bin -ArgumentList "join","127.0.0.1:7788","--code",$code,"--data-dir",(Join-Path $root "w$i") `
            -RedirectStandardOutput (Join-Path $root "w$i.log") -RedirectStandardError (Join-Path $root "w$i.err") -PassThru -WindowStyle Hidden
        Start-Sleep -Milliseconds 700
    }
    Start-Sleep -Seconds 2
    & $Bin nodes

    Say "Nine quick jobs: Round Robin spreads them evenly"
    foreach ($i in 1..9) { & $Bin run --detach -- cmd /c echo "job $i" | Out-Null }
    Start-Sleep -Seconds 6
    & $Bin jobs

    Say "One job, output returned to you"
    & $Bin run -- cmd /c echo hello from a worker

    Say "Ship a folder to a worker and get a result file back"
    $proj = Join-Path $root "proj"
    New-Item -ItemType Directory $proj | Out-Null
    Set-Content (Join-Path $proj "data.txt") "21"
    & $Bin run --files $proj --out out.txt -- powershell -NoProfile -Command "[int](Get-Content data.txt) * 2 | Set-Content out.txt"
    $job = (& $Bin jobs | Select-Object -Last 1).Trim().Split(" ")[0]
    & $Bin fetch $job -o (Join-Path $root "got")
    Get-Content (Join-Path $root "got\out.txt")

    Say "Stop worker 3 while it runs a job (it becomes DEAD, the job LOST)"
    foreach ($i in 1..3) { & $Bin run --detach --timeout 120 -- ping -n 40 127.0.0.1 | Out-Null }
    Start-Sleep -Seconds 2
    Stop-Process -Id $procs[3].Id -Force
    Write-Host "(waiting about 18 s for failure detection...)"
    Start-Sleep -Seconds 18
    & $Bin nodes
    & $Bin jobs | Select-Object -Last 3
}
finally {
    Say "Done. Cleaning up."
    foreach ($p in $procs) { if ($p -and -not $p.HasExited) { Stop-Process -Id $p.Id -Force -ErrorAction SilentlyContinue } }
    Get-Process ping -ErrorAction SilentlyContinue | Stop-Process -Force -ErrorAction SilentlyContinue
}
