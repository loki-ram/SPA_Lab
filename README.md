# LLM Observability Platform

Real-time, context-aware observability and anomaly detection for multi-agent LLM workflows.

## Architecture
Observability platform processing LLM traces, telemetry, and metrics via Kafka to Elasticsearch.

## Prerequisites
- Windows 10/11 (64-bit)
- Kafka installed at `C:\kafka`
- Java 17 (Eclipse Temurin JDK)
- Python 3.11+
- Git

## Quick Start
1. Clone the repository
2. Run `.\infra\scripts\install.ps1` to validate Kafka and set up the Python environment
3. Copy `.env.example` to `.env` and fill in API keys (optional for demo)
4. Place KB documents in `workload\kb\` and run `python workload\scripts\ingest_kb.py`
5. `.\run.ps1 up` to start all services
6. `.\run.ps1 demo` to replay fixture events and see the dashboard

The RAG ingester reads `.pdf`, `.md`, and `.txt` files from `workload\kb\`,
creates overlapping chunks, embeds them with the configured MiniLM model, and
upserts them into `workload\chroma_db`. Re-running the command is safe. Use
`python workload\scripts\ingest_kb.py --reset` to rebuild the collection.

## run.ps1 Targets
| Target | Description |
|---|---|
| `up` | Start all services |
| `down` | Stop all services |
| `status` | Show running services and memory |
| `demo` | Replay fixture events |
| `test` | Run all tests |
| `build-streams` | Build Java Streams JAR |
| `eval-tools` | Run E3, E4, E5 experiments |

## Kafka CLI Quick Reference
```bash
# List topics
.\infra\kafka\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
```

## Running Experiments
### E7: Quota Measurement
### E1: Detection Quality (resumable)
### E3: Throughput
### E4: Consumer Lag
### E5: Overhead

## Where Results Are Written
eval/results/<run_id>/

## Operator Runbook (Section 17)
Refer to operator manual for full troubleshooting steps.

## Repository Structure
```
llm-observability/
├── eval/
├── infra/
├── sink/
└── workload/
```
