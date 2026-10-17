$ErrorActionPreference = 'Stop'
$ProjectRoot = Resolve-Path (Join-Path $PSScriptRoot "..\..")
$ServicesDir = Join-Path $ProjectRoot "infra\services"
$DataDir = Join-Path $ProjectRoot "data"
$LogsDir = Join-Path $ProjectRoot "logs"
$KafkaDir = "C:\kafka"
$KafkaLogsDir = Join-Path $ProjectRoot "data\kafka-logs"

New-Item -ItemType Directory -Force -Path (Join-Path $DataDir "kafka-logs") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $DataDir "es-data") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $DataDir "grafana-data") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $DataDir "grafana-plugins") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $LogsDir "elasticsearch") | Out-Null
New-Item -ItemType Directory -Force -Path (Join-Path $LogsDir "grafana") | Out-Null

Write-Host "Starting Kafka..."
if (Test-Path (Join-Path $KafkaDir "bin\windows\kafka-server-start.bat")) {
    $KafkaReady = Test-NetConnection -ComputerName 127.0.0.1 -Port 9092 -InformationLevel Quiet
    if ($KafkaReady) {
        Write-Host "Kafka is already running on 127.0.0.1:9092."
    } else {
        $Env:KAFKA_HEAP_OPTS = "-Xmx512M -Xms512M"
        $KafkaStart = Join-Path $KafkaDir "bin\windows\kafka-server-start.bat"
        $KafkaStorage = Join-Path $KafkaDir "bin\windows\kafka-storage.bat"
        $KafkaConfig = Join-Path $ProjectRoot "infra\config\kafka\server.properties"

        if (!(Test-Path (Join-Path $KafkaLogsDir "meta.properties"))) {
            Write-Host "Formatting Kafka KRaft storage..."
            $ClusterId = (& $KafkaStorage random-uuid).Trim()
            if ($LASTEXITCODE -ne 0 -or !$ClusterId) {
                throw "Unable to generate a Kafka KRaft cluster ID."
            }
            & $KafkaStorage format -t $ClusterId -c $KafkaConfig --ignore-formatted
            if ($LASTEXITCODE -ne 0) {
                throw "Kafka KRaft storage formatting failed."
            }
        }

        $KafkaCommand = "/d /c `"`"$KafkaStart`" `"$KafkaConfig`"`""
        Start-Process -FilePath "cmd.exe" -ArgumentList $KafkaCommand `
            -WorkingDirectory $ProjectRoot -RedirectStandardOutput (Join-Path $LogsDir "kafka.log") `
            -RedirectStandardError (Join-Path $LogsDir "kafka-error.log") -WindowStyle Hidden
    }
} else {
    throw "Kafka was not found at $KafkaDir. Verify the existing Kafka installation contains bin\windows\kafka-server-start.bat."
}

if (!$KafkaReady) {
    Write-Host "Waiting for Kafka on 127.0.0.1:9092..."
    for ($attempt = 1; $attempt -le 30; $attempt++) {
        Start-Sleep -Seconds 1
        if ((Test-NetConnection -ComputerName 127.0.0.1 -Port 9092 -InformationLevel Quiet) -eq $true) {
            $KafkaReady = $true
            break
        }
    }
}
if (!$KafkaReady) {
    $KafkaErrorLog = Join-Path $LogsDir "kafka-error.log"
    if (Test-Path $KafkaErrorLog) {
        Get-Content $KafkaErrorLog -Tail 40
    }
    throw "Kafka did not become ready on localhost:9092. Check logs\kafka.log."
}

Write-Host "Creating topics..."
& (Join-Path $PSScriptRoot "create_topics.ps1")

Write-Host "Starting Elasticsearch..."
$EsDir = Get-ChildItem -Path $ServicesDir -Filter "elasticsearch-*" | Select-Object -First 1
if (!$EsDir) {
    throw "Elasticsearch was not found in $ServicesDir. Extract an Elasticsearch Windows distribution there before running .\run.ps1 up."
} else {
    $EsStart = Join-Path $EsDir.FullName "bin\elasticsearch.bat"
    $EsConfigDir = Join-Path $EsDir.FullName "config"
    $Env:ES_PATH_CONF = $EsConfigDir
    $Env:ES_JAVA_OPTS = "-Xms512m -Xmx512m"
    $EsDataAbsolute = Join-Path $ProjectRoot "data\es-data"
    $EsLogsAbsolute = Join-Path $ProjectRoot "logs\elasticsearch"
    $EsTempAbsolute = Join-Path $ProjectRoot "data\es-tmp"
    New-Item -ItemType Directory -Force -Path $EsTempAbsolute | Out-Null
    $Env:ES_TMPDIR = $EsTempAbsolute
    $EsCommand = "/d /c `"`"$EsStart`" -Epath.data=`"$EsDataAbsolute`" -Epath.logs=`"$EsLogsAbsolute`" -Ediscovery.type=single-node -Enetwork.host=127.0.0.1 -Ehttp.port=9200 -Expack.security.enabled=false -Expack.security.enrollment.enabled=false > `"$LogsDir\elasticsearch.log`" 2>&1`""
    Start-Process -FilePath "cmd.exe" -ArgumentList $EsCommand `
        -WorkingDirectory $ProjectRoot -WindowStyle Hidden
    Write-Host "Waiting for Elasticsearch on 127.0.0.1:9200..."
    $EsReady = $false
    for ($attempt = 1; $attempt -le 30; $attempt++) {
        Start-Sleep -Seconds 1
        try {
            $response = Invoke-RestMethod -Uri "http://127.0.0.1:9200" -TimeoutSec 2
            if ($response) {
                $EsReady = $true
                break
            }
        } catch {
        }
    }
    if (!$EsReady) {
        $EsLog = Join-Path $LogsDir "elasticsearch.log"
        if (Test-Path $EsLog) {
            Get-Content $EsLog -Tail 60
        }
        throw "Elasticsearch did not become ready on 127.0.0.1:9200."
    }
}

Write-Host "Starting Grafana..."
$GrafanaDir = Get-ChildItem -Path $ServicesDir -Filter "grafana-*" | Select-Object -First 1
if (!$GrafanaDir) {
    throw "Grafana was not found in $ServicesDir. Extract a Grafana Windows distribution there before running .\run.ps1 up."
} else {
    $GrafanaStart = Join-Path $GrafanaDir.FullName "bin\grafana-server.exe"
    $GrafanaConfig = Join-Path $ProjectRoot "infra\config\grafana\grafana.ini"
    $GrafanaHome = $GrafanaDir.FullName
    $GrafanaDataAbsolute = Join-Path $ProjectRoot "data\grafana-data"
    $GrafanaLogsAbsolute = Join-Path $ProjectRoot "logs\grafana"
    $GrafanaPluginsAbsolute = Join-Path $ProjectRoot "data\grafana-plugins"
    $GrafanaProvisioningAbsolute = Join-Path $ProjectRoot "infra\config\grafana\provisioning"
    $GrafanaBundledProvisioning = Join-Path $GrafanaHome "conf\provisioning"
    Copy-Item (Join-Path $GrafanaProvisioningAbsolute "*") $GrafanaBundledProvisioning -Recurse -Force
    $GrafanaDashboardDir = (Join-Path $ProjectRoot "infra\config\grafana\dashboards").Replace('\', '/')
    $GrafanaDashboardProviders = @(
        (Join-Path $GrafanaProvisioningAbsolute "dashboards\dashboards.yaml"),
        (Join-Path $GrafanaBundledProvisioning "dashboards\dashboards.yaml")
    )
    foreach ($GrafanaDashboardProvider in $GrafanaDashboardProviders) {
        $ProviderContent = Get-Content $GrafanaDashboardProvider -Raw
        $ProviderContent = $ProviderContent -replace "(?m)^\s+path:.*$", "      path: '$GrafanaDashboardDir'"
        Set-Content -Path $GrafanaDashboardProvider -Value $ProviderContent -Encoding utf8
    }
    $GrafanaCommand = "/d /c `"`"$GrafanaStart`" -config `"$GrafanaConfig`" -homepath `"$GrafanaHome`" `"cfg:paths.data=$GrafanaDataAbsolute`" `"cfg:paths.logs=$GrafanaLogsAbsolute`" `"cfg:paths.plugins=$GrafanaPluginsAbsolute`" `"cfg:paths.provisioning=$GrafanaProvisioningAbsolute`"`""
    Start-Process -FilePath "cmd.exe" -ArgumentList $GrafanaCommand `
        -WorkingDirectory $ProjectRoot -RedirectStandardOutput "$LogsDir\grafana.log" `
        -RedirectStandardError "$LogsDir\grafana-error.log" -WindowStyle Hidden
}

Write-Host "Infrastructure started."
