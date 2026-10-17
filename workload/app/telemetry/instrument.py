import time
import uuid
import logging
from contextlib import contextmanager
from typing import Optional, Dict, Any

from .schema import TelemetryEvent
from .emitter import emitter

logger = logging.getLogger(__name__)

class TracingContext:
    def __init__(self, run_id: str, run_mode: str, workflow_type: str, task_type: str):
        self.trace_id = str(uuid.uuid4())
        self.run_id = run_id
        self.run_mode = run_mode
        self.workflow_type = workflow_type
        self.task_type = task_type
        self._span_stack = []

    def push_span(self, span_id: str):
        self._span_stack.append(span_id)

    def pop_span(self):
        if self._span_stack:
            self._span_stack.pop()

    @property
    def parent_span_id(self) -> Optional[str]:
        if len(self._span_stack) > 1:
            return self._span_stack[-2]
        return None

    @property
    def current_span_id(self) -> Optional[str]:
        if self._span_stack:
            return self._span_stack[-1]
        return None

@contextmanager
def instrument_stage(stage: str, agent: str, ctx: TracingContext, **kwargs):
    span_id = str(uuid.uuid4())
    ctx.push_span(span_id)
    start_time = int(time.time() * 1000)
    
    event_data = {
        "event_id": str(uuid.uuid4()),
        "trace_id": ctx.trace_id,
        "run_id": ctx.run_id,
        "run_mode": ctx.run_mode,
        "workflow_type": ctx.workflow_type,
        "task_type": ctx.task_type,
        "agent": agent,
        "stage": stage,
        "span_id": span_id,
        "parent_span_id": ctx.parent_span_id,
        "start_timestamp": start_time,
    }
    
    # Allow passing additional data (like retrieval_source) via kwargs
    event_data.update(kwargs)
    
    result_meta: Dict[str, Any] = {}
    
    try:
        yield result_meta
        status = result_meta.get("status", "success")
        end_time = int(time.time() * 1000)
        
        event = TelemetryEvent(
            **event_data,
            event_type="completed",
            status=status,
            timestamp=end_time,
            latency_ms=end_time - start_time,
            **{k: v for k, v in result_meta.items() if hasattr(TelemetryEvent, k) and k != "status"}
        )
        emitter.emit(event)
    except Exception as e:
        end_time = int(time.time() * 1000)
        error_type = type(e).__name__
        error_message = str(e)
        
        try:
            event = TelemetryEvent(
                **event_data,
                event_type="failed",
                status="error",
                timestamp=end_time,
                latency_ms=end_time - start_time,
                error_type=error_type,
                error_message=error_message,
                **{k: v for k, v in result_meta.items() if hasattr(TelemetryEvent, k) and k != "status"}
            )
            emitter.emit(event)
        except Exception as emit_err:
            logger.error(f"Failed to emit telemetry on exception: {emit_err}")
        
        raise
    finally:
        ctx.pop_span()

@contextmanager
def instrument_agent(agent_name: str, ctx: TracingContext):
    with instrument_stage(stage="agent", agent=agent_name, ctx=ctx) as meta:
        yield meta

@contextmanager
def instrument_workflow(ctx: TracingContext):
    with instrument_stage(stage="workflow", agent="orchestrator", ctx=ctx) as meta:
        yield meta
