# Runs the Step 2 verification and Step 3 simulations against the CCS Cloud nodes.
# Usage (from the repo root):  powershell -File scripts\test_cloud.ps1 [-Runs 3]
param([int]$Runs = 3)
$root = Split-Path $PSScriptRoot -Parent
Set-Location $root

# DB_USER / DB_PASSWORD / DB_NAME come from the gitignored .env.cloud
Get-Content .env.cloud | Where-Object { $_ -match '^\s*[^#].*=' } | ForEach-Object {
  $k, $v = $_ -split '=', 2
  Set-Item -Path "env:$($k.Trim())" -Value $v.Trim()
}
$env:DB1_HOST = '103.231.240.136'; $env:DB1_PORT = '61081'   # server0 (central)
$env:DB2_HOST = '103.231.240.136'; $env:DB2_PORT = '61082'   # server1
$env:DB3_HOST = '103.231.240.136'; $env:DB3_PORT = '61083'   # server2

Write-Host "== Step 2: verify fragmentation ==" -ForegroundColor Cyan
node tests/verify_step2.js
if ($LASTEXITCODE -ne 0) { Write-Host "Step 2 verification failed - check that all 3 containers are started in Proxmox." -ForegroundColor Red; exit 1 }

Write-Host "== Step 3: concurrency + replication ($Runs runs) ==" -ForegroundColor Cyan
node tests/step3.js $Runs
exit $LASTEXITCODE