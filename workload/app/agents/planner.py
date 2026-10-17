import json
import logging
import re
from typing import Tuple, List
from ..config import PLANNER_MAX_TOKENS
from ..telemetry.instrument import instrument_agent, TracingContext
from ..tools.llm import LLMTool

logger = logging.getLogger(__name__)

class PlannerAgent:
    def __init__(self, llm: LLMTool):
        self.llm = llm

    @staticmethod
    def _extract_sub_questions(response_text: str, query: str) -> List[str]:
        text = response_text.strip()
        if text.startswith("```"):
            text = re.sub(r"^```(?:json)?\s*", "", text, flags=re.IGNORECASE)
            text = re.sub(r"\s*```$", "", text)

        candidates = []
        try:
            parsed = json.loads(text)
            if isinstance(parsed, list):
                candidates = [item.strip() for item in parsed if isinstance(item, str) and item.strip()]
            elif isinstance(parsed, dict):
                values = parsed.get("sub_questions") or parsed.get("questions")
                if isinstance(values, list):
                    candidates = [item.strip() for item in values if isinstance(item, str) and item.strip()]
        except json.JSONDecodeError:
            match = re.search(r"\[[\s\S]*\]", text)
            if match:
                try:
                    parsed = json.loads(match.group(0))
                    if isinstance(parsed, list):
                        candidates = [item.strip() for item in parsed if isinstance(item, str) and item.strip()]
                except json.JSONDecodeError:
                    pass

        if len(candidates) < 2:
            candidates = [
                re.sub(r"^\s*(?:[-*]|\d+[.)])\s*", "", line).strip()
                for line in response_text.splitlines()
                if re.sub(r"^\s*(?:[-*]|\d+[.)])\s*", "", line).strip()
            ]

        candidates = [item for item in candidates if item.lower() not in {"sub-questions", "questions"}]
        if len(candidates) >= 2:
            return candidates[:2]

        # Keep the workflow usable when a model ignores the output-format instruction.
        return [
            f"What are the key concepts and facts needed to answer: {query}",
            f"What practical implications, comparisons, or examples are relevant to: {query}",
        ]

    def plan(self, query: str, task_type: str, ctx: TracingContext) -> Tuple[List[str], str]:
        with instrument_agent("planner", ctx) as meta:
            prompt = (
                f"You are a planner. Split the following query into EXACTLY 2 distinct sub-questions.\n"
                f"Return ONLY a JSON list of 2 strings.\n"
                f"Query: {query}\n"
                f"Task Type: {task_type}"
            )
            
            try:
                response_text, in_tok, out_tok, tot_tok = self.llm.invoke(
                    prompt=prompt,
                    max_tokens=PLANNER_MAX_TOKENS,
                    agent="planner",
                    ctx=ctx
                )
                
                sub_questions = self._extract_sub_questions(response_text, query)
                meta["status"] = "success"
                return sub_questions[:2], "success"
            except Exception as e:
                logger.error(f"Planner failed: {e}")
                meta["status"] = "error"
                return [], "error"
