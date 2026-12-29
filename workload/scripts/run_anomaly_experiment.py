"""Generate a reproducible two-model anomaly-detection experiment.

The script does not call Groq. It publishes controlled telemetry for two model
contexts: a normal baseline followed by latency/token/error outliers. This
allows the rule and context-aware statistical detectors to be compared without
spending API quota.

Run from the repository root:

    python workload/scripts/run_anomaly_experiment.py \
        --models model-a model-b \
        --baseline 35 \
        --outliers 5
"""

from __future__ import annotations

import argparse
import json
import os
import time
import uuid
from pathlib import Path
from typing import Any

from confluent_kafka import Producer
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[2] / ".env")

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
TOPIC = os.environ.get("KAFKA_TELEMETRY_TOPIC", "llm-telemetry")
WORKFLOW_TYPE = "two-model-anomaly-experiment"
TASK_TYPE = "anomaly-benchmark"
AGENT = "anomaly-benchmark-agent"
STAGE = "llm_invocation"


def create_event(
    model: str,
    run_id: str,
    sequence: int,
    *,
    latency_ms: int,
    total_tokens: int,
    status: str,
) -> dict[str, Any]:
    timestamp = int(time.time() * 1000)
    trace_id = str(uuid.uuid4())
    return {
        "event_id": str(uuid.uuid4()),
        "trace_id": trace_id,
        "span_id": str(uuid.uuid4()),
        "run_id": run_id,
        "run_mode": "anomaly-experiment",
        "workflow_type": WORKFLOW_TYPE,
        "task_type": TASK_TYPE,
        "agent": AGENT,
        "stage": STAGE,
        "event_type": "completed",
        "status": status,
        "model": model,
        "timestamp": timestamp,
        "start_timestamp": timestamp - latency_ms,
        "latency_ms": latency_ms,
        "input_tokens": 100,
        "output_tokens": max(1, total_tokens - 100),
        "total_tokens": total_tokens,
        "retrieval_count": 3,
        "retry_count": 0,
        "fallback_used": False,
    }


def publish(producer: Producer, event: dict[str, Any]) -> None:
    producer.produce(
        TOPIC,
        key=event["trace_id"],
        value=json.dumps(event),
    )
    producer.poll(0)


def run_model(
    producer: Producer,
    model: str,
    baseline_count: int,
    outlier_count: int,
) -> str:
    run_id = f"anomaly-{int(time.time())}-{model.replace('/', '_')}"

    for sequence in range(baseline_count):
        publish(
            producer,
            create_event(
                model,
                run_id,
                sequence,
                latency_ms=250 + (sequence % 5) * 25,
                total_tokens=120,
                status="success",
            ),
        )

    for sequence in range(outlier_count):
        publish(
            producer,
            create_event(
                model,
                run_id,
                baseline_count + sequence,
                latency_ms=5000,
                total_tokens=2500,
                status="success",
            ),
        )

    for sequence in range(outlier_count):
        publish(
            producer,
            create_event(
                model,
                run_id,
                baseline_count + outlier_count + sequence,
                latency_ms=5000,
                total_tokens=2500,
                status="error",
            ),
        )

    return run_id


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate two-model telemetry for rule/statistical anomaly comparison."
    )
    parser.add_argument("--models", nargs=2, required=True, help="Two exact model IDs.")
    parser.add_argument("--baseline", type=int, default=35, help="Normal events per model.")
    parser.add_argument("--outliers", type=int, default=5, help="Outlier events per type/model.")
    args = parser.parse_args()

    if args.baseline < 30:
        raise ValueError("--baseline must be at least 30 for statistical warm-up.")
    if args.outliers < 3:
        raise ValueError("--outliers must be at least 3 for detector emission.")

    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    run_ids = {}
    try:
        for model in args.models:
            run_ids[model] = run_model(
                producer,
                model,
                args.baseline,
                args.outliers,
            )
        producer.flush(30)
    finally:
        producer.flush(30)

    print(json.dumps({"topic": TOPIC, "run_ids": run_ids}, indent=2))


if __name__ == "__main__":
    main()
