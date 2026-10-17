import os
import json
import logging
from datetime import datetime
from .tools.llm import LLMTool, RateLimitError
from .tools.web_search import WebSearchTool, BudgetExhaustedError
from .tools.rag import RAGTool
from .graph import WorkflowOrchestrator
from .telemetry.instrument import TracingContext
from .config import DAILY_TOKEN_BUDGET

logger = logging.getLogger(__name__)

class RequestRunner:
    def __init__(self):
        self.llm = LLMTool()
        self.web = WebSearchTool()
        self.rag = RAGTool()
        self.orchestrator = WorkflowOrchestrator(self.llm, self.web, self.rag)
        
    def run_single(self, query: str, task_type: str, run_id: str, run_mode: str = "live"):
        ctx = TracingContext(run_id=run_id, run_mode=run_mode, workflow_type="standard", task_type=task_type)
        
        # We can implement daily budget tracking here or via state files.
        state_file = os.path.join(os.getcwd(), ".state", f"{run_id}.json")
        os.makedirs(os.path.dirname(state_file), exist_ok=True)
        
        state = {"tokens_today": 0, "last_day": datetime.now().strftime("%Y-%m-%d"), "scenario_position": 0, "requests_done": 0, "queries_used": []}
        if os.path.exists(state_file):
            try:
                with open(state_file, "r") as f:
                    state.update(json.load(f))
            except Exception:
                pass
                
        today = datetime.now().strftime("%Y-%m-%d")
        if state["last_day"] != today:
            state["tokens_today"] = 0
            state["last_day"] = today
            
        if state["tokens_today"] >= DAILY_TOKEN_BUDGET:
            logger.warning("Daily token budget reached.")
            return False

        try:
            self.orchestrator.run(query, task_type, ctx)
            
            # Approximating token usage updates by reading tool states would be ideal, but for now we just pass through
            # the telemetry records it natively.
            
            state["requests_done"] += 1
            with open(state_file, "w") as f:
                json.dump(state, f)
                
            return True
        except BudgetExhaustedError:
            logger.warning("Budget exhausted.")
            return False
        except Exception as e:
            logger.error(f"Run failed: {e}")
            return False
