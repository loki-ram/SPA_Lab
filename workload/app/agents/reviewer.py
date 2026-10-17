import logging
from typing import Tuple
from ..config import REVIEWER_MAX_TOKENS
from ..telemetry.instrument import instrument_agent, TracingContext
from ..tools.llm import LLMTool

logger = logging.getLogger(__name__)

class ReviewerAgent:
    def __init__(self, llm: LLMTool):
        self.llm = llm

    def review(self, res1: str, res2: str, ctx: TracingContext) -> Tuple[str, str]:
        with instrument_agent("reviewer", ctx) as meta:
            degraded = (res1 == "NO_EVIDENCE" or res2 == "NO_EVIDENCE" or not res1 or not res2)
            
            prompt = (
                f"You are a reviewer. Combine the following two research results into a final answer.\n"
                f"Result 1: {res1}\n"
                f"Result 2: {res2}"
            )
            
            try:
                answer, _, _, _ = self.llm.invoke(
                    prompt=prompt,
                    max_tokens=REVIEWER_MAX_TOKENS,
                    agent="reviewer",
                    ctx=ctx
                )
                status = "degraded" if degraded else "success"
                meta["status"] = status
                return answer, status
            except Exception as e:
                logger.error(f"Reviewer LLM failed: {e}")
                meta["status"] = "error"
                return "Failed to generate final answer.", "error"
