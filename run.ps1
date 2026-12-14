# One-command start: .\run.ps1   (stop with: .\run.ps1 -Down)
param([switch]$Down)
Set-Location $PSScriptRoot

if ($Down) { docker compose down; return }

docker compose up -d --build
if ($LASTEXITCODE -ne 0) { throw "docker compose failed" }

$base = "http://127.0.0.1:8001"
Write-Host "Waiting for gateway..."
for ($i = 0; $i -lt 60; $i++) {
    try { Invoke-WebRequest "$base/docs" -UseBasicParsing -TimeoutSec 2 | Out-Null; break } catch { Start-Sleep 2 }
}
Write-Host "API docs:  $base/docs"
Write-Host "Dev token: $base/dev/token"
Write-Host "RabbitMQ:  http://127.0.0.1:15672"
Write-Host "Logs:      docker compose logs -f"
