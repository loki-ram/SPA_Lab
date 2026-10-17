$ErrorActionPreference = 'Stop'

Write-Host "Service Memory Usage:" -ForegroundColor Cyan

$grafana = Get-Process grafana-server -ErrorAction SilentlyContinue
if ($grafana) {
    Write-Host "Grafana (PID $($grafana.Id)): $([math]::Round($grafana.WorkingSet64 / 1MB, 2)) MB"
}

$javaProcs = Get-WmiObject Win32_Process -Filter "Name='java.exe'"
foreach ($proc in $javaProcs) {
    if ($proc.CommandLine -match "elasticsearch") {
        Write-Host "Elasticsearch (PID $($proc.ProcessId)): $([math]::Round($proc.WorkingSetSize / 1MB, 2)) MB"
    } elseif ($proc.CommandLine -match "kafka\.Kafka") {
        Write-Host "Kafka (PID $($proc.ProcessId)): $([math]::Round($proc.WorkingSetSize / 1MB, 2)) MB"
    }
}
