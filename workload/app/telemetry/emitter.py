import json
import logging
import atexit
from typing import Optional
from confluent_kafka import Producer
from .schema import TelemetryEvent
from ..config import TELEMETRY_ENABLED, KAFKA_BOOTSTRAP_SERVERS

logger = logging.getLogger(__name__)

class TelemetryEmitter:
    _instance: Optional['TelemetryEmitter'] = None

    def __init__(self):
        self.enabled = TELEMETRY_ENABLED
        self.producer = None
        self.telemetry_dropped = 0
        if self.enabled:
            try:
                self.producer = Producer({
                    'bootstrap.servers': KAFKA_BOOTSTRAP_SERVERS,
                    'linger.ms': 5,
                    'acks': 1,
                    'queue.buffering.max.messages': 10000
                })
            except Exception as e:
                logger.error(f"Failed to initialize Kafka producer: {e}")
                self.producer = None

    @classmethod
    def get_instance(cls) -> 'TelemetryEmitter':
        if cls._instance is None:
            cls._instance = cls()
        return cls._instance

    def emit(self, event: TelemetryEvent):
        if not self.enabled or not self.producer:
            return
        try:
            event.validate()
            payload = json.dumps(event.to_dict()).encode('utf-8')
            self.producer.produce(
                topic="llm-telemetry",
                key=event.trace_id.encode('utf-8'),
                value=payload
            )
            self.producer.poll(0)
        except BufferError:
            self.telemetry_dropped += 1
            if self.telemetry_dropped % 100 == 1:
                logger.warning(f"Kafka buffer full, dropped {self.telemetry_dropped} telemetry events so far.")
        except Exception as e:
            logger.error(f"Failed to emit telemetry: {e}")

    def flush(self):
        if self.producer:
            self.producer.flush()

emitter = TelemetryEmitter.get_instance()
atexit.register(emitter.flush)
