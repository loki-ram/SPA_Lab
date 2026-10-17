$ErrorActionPreference = 'Stop'
$ProjectRoot = Resolve-Path (Join-Path $PSScriptRoot "..\..")
$KafkaDir = "C:\kafka"

if (!(Test-Path (Join-Path $KafkaDir "bin\windows\kafka-topics.bat"))) {
    throw "Kafka CLI was not found at $KafkaDir. Verify the existing Kafka installation contains bin\windows\kafka-topics.bat."
}

$KafkaTopics = Join-Path $KafkaDir "bin\windows\kafka-topics.bat"

$Topics = @(
    @{ Name = "llm-telemetry"; Partitions = 3; Config = "retention.ms=604800000" },
    @{ Name = "llm-metrics"; Partitions = 3; Config = "retention.ms=604800000" },
    @{ Name = "llm-anomalies"; Partitions = 3; Config = "retention.ms=2592000000" },
    @{ Name = "llm-traces"; Partitions = 3; Config = "retention.ms=604800000" }
)

foreach ($topic in $Topics) {
    Write-Host "Creating topic $($topic.Name)..."
    & $KafkaTopics --create --if-not-exists --bootstrap-server localhost:9092 --partitions $topic.Partitions --topic $topic.Name --config $topic.Config
}
