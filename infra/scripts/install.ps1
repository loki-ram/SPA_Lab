$ErrorActionPreference = 'Stop'
$ProjectRoot = Resolve-Path (Join-Path $PSScriptRoot "..\..")
$ServicesDir = Join-Path $ProjectRoot "infra\services"
$DataDir = Join-Path $ProjectRoot "data"
$LogsDir = Join-Path $ProjectRoot "logs"
$StateDir = Join-Path $ProjectRoot ".state"
$KafkaDir = "C:\kafka"

New-Item -ItemType Directory -Force -Path $ServicesDir | Out-Null
New-Item -ItemType Directory -Force -Path $DataDir | Out-Null
New-Item -ItemType Directory -Force -Path $LogsDir | Out-Null
New-Item -ItemType Directory -Force -Path $StateDir | Out-Null

if (!(Test-Path (Join-Path $KafkaDir "bin\windows\kafka-server-start.bat"))) {
    throw "Kafka was not found at $KafkaDir. Verify the existing Kafka installation contains bin\windows\kafka-server-start.bat."
}
Write-Host "Using existing Kafka installation at $KafkaDir."
Write-Host "Please ensure Elasticsearch and Grafana are manually downloaded/extracted to infra\services if URLs are missing."
Write-Host "Creating Python venv..."
$WorkloadDir = Join-Path $ProjectRoot "workload"
if (!(Test-Path (Join-Path $WorkloadDir ".venv"))) {
    python -m venv (Join-Path $WorkloadDir ".venv")
}

Write-Host "Installing python dependencies..."
$PythonExe = Join-Path $WorkloadDir ".venv\Scripts\python.exe"
& $PythonExe -m pip install torch --index-url https://download.pytorch.org/whl/cpu
if (Test-Path (Join-Path $WorkloadDir "requirements.txt")) {
    & $PythonExe -m pip install -r (Join-Path $WorkloadDir "requirements.txt")
}
Write-Host "Installation complete."
