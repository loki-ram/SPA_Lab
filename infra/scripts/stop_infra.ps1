$ErrorActionPreference = 'Stop'
$ProjectRoot = Resolve-Path (Join-Path $PSScriptRoot "..\..")
$LogsDir = Join-Path $ProjectRoot "logs"

Write-Host "Stopping Grafana..."
Get-Process grafana-server -ErrorAction SilentlyContinue | Stop-Process -Force

Write-Host "Stopping Elasticsearch..."
# Note: In Windows, ES bat script spawns java process
$esProcesses = Get-WmiObject Win32_Process -Filter "Name='java.exe' and CommandLine LIKE '%elasticsearch%'"
foreach ($proc in $esProcesses) {
    Stop-Process -Id $proc.ProcessId -Force -ErrorAction SilentlyContinue
}

Write-Host "Stopping Kafka..."
$kafkaProcesses = Get-WmiObject Win32_Process -Filter "Name='java.exe' and CommandLine LIKE '%kafka.Kafka%'"
foreach ($proc in $kafkaProcesses) {
    Stop-Process -Id $proc.ProcessId -Force -ErrorAction SilentlyContinue
}

Write-Host "Infrastructure stopped."
