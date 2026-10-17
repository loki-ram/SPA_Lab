from dataclasses import dataclass, asdict
from typing import Optional
import time
import uuid

@dataclass
class TelemetryEvent:
    event_id: str
    trace_id: str
    run_id: str
    run_mode: str
    workflow_type: str
    task_type: str
    agent: str
    stage: str
    event_type: str
    status: str
    timestamp: int
    start_timestamp: int
    latency_ms: int
    
    span_id: Optional[str] = None
    parent_span_id: Optional[str] = None
    
    error_type: Optional[str] = None
    error_message: Optional[str] = None
    
    model: Optional[str] = None
    input_tokens: Optional[int] = None
    output_tokens: Optional[int] = None
    total_tokens: Optional[int] = None
    
    retrieval_count: Optional[int] = None
    retrieval_source: Optional[str] = None
    
    retry_count: int = 0
    fallback_used: bool = False

    def to_dict(self):
        d = asdict(self)
        if self.error_message and len(self.error_message) > 200:
            d["error_message"] = self.error_message[:197] + "..."
        return d

    def validate(self):
        required = ["trace_id", "agent", "stage", "timestamp", "event_type"]
        d = asdict(self)
        for req in required:
            if d.get(req) is None:
                raise ValueError(f"Missing required field: {req}")
