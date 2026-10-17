import json
import logging
import os
import signal
import time
import uuid

from confluent_kafka import KafkaException, Producer


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)
logger = logging.getLogger("loadgen")

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.environ.get("KAFKA_TELEMETRY_TOPIC", "llm-telemetry")
EVENTS_PER_SECOND = float(os.environ.get("LOADGEN_EVENTS_PER_SECOND", "1"))
RUN_SECONDS = int(os.environ.get("LOADGEN_RUN_SECONDS", "0"))

running = True


def stop(_signal, _frame):
    global running
    running = False


def delivery_report(error, message):
    if error is not None:
        logger.error("Failed to deliver event: %s", error)


def create_event(sequence: int, stage: str) -> dict:
    now_ms = int(time.time() * 1000)
    trace_id = str(uuid.uuid4())
    return {
        "event_id": str(uuid.uuid4()),
        "trace_id": trace_id,
        "span_id": str(uuid.uuid4()),
        "run_id": f"loadgen-{sequence}",
        "run_mode": "demo",
        "workflow_type": "rag",
        "task_type": "question_answering",
        "agent": "demo-agent",
        "stage": stage,
        "event_type": "completed",
        "status": "success",
        "model": "demo-model",
        "timestamp": now_ms,
        "start_timestamp": now_ms - 250,
        "latency_ms": 250 + (sequence % 5) * 50,
        "input_tokens": 80,
        "output_tokens": 40,
        "total_tokens": 120,
        "retrieval_count": 3,
        "retry_count": 0,
        "fallback_used": False,
    }


def main():
    if EVENTS_PER_SECOND <= 0:
        raise ValueError("LOADGEN_EVENTS_PER_SECOND must be greater than zero")

    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "client.id": "llm-observability-loadgen",
        }
    )
    interval = 1.0 / EVENTS_PER_SECOND
    deadline = time.monotonic() + RUN_SECONDS if RUN_SECONDS > 0 else None
    sequence = 0

    logger.info(
        "Producing telemetry to %s at %.2f events/sec",
        TOPIC,
        EVENTS_PER_SECOND,
    )
    try:
        while running and (deadline is None or time.monotonic() < deadline):
            stage = ("workflow", "agent", "retrieval", "llm_invocation")[sequence % 4]
            event = create_event(sequence, stage)
            producer.produce(
                TOPIC,
                key=event["trace_id"],
                value=json.dumps(event),
                on_delivery=delivery_report,
            )
            producer.poll(0)
            sequence += 1
            time.sleep(interval)
    except BufferError as error:
        logger.error("Kafka producer queue is full: %s", error)
        raise
    except KafkaException:
        logger.exception("Kafka producer failed")
        raise
    finally:
        producer.flush(10)
        logger.info("Produced %d telemetry events", sequence)


if __name__ == "__main__":
    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)
    main()
