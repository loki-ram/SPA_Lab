import logging
from typing import Tuple
from ..config import RESEARCHER_MAX_TOKENS, TASK_TYPE_SOURCE_MAPPING, RAG_TOP_K, MAX_CONTEXT_CHARS
from ..telemetry.instrument import instrument_agent, TracingContext
from ..tools.llm import LLMTool
from ..tools.web_search import WebSearchTool, BudgetExhaustedError
from ..tools.rag import RAGTool

logger = logging.getLogger(__name__)

class ResearcherAgent:
    def __init__(self, llm: LLMTool, web: WebSearchTool, rag: RAGTool):
        self.llm = llm
        self.web = web
        self.rag = rag

    def research(self, sub_question: str, task_type: str, agent_name: str, ctx: TracingContext) -> Tuple[str, str, bool]:
        with instrument_agent(agent_name, ctx) as meta:
            source = TASK_TYPE_SOURCE_MAPPING.get(task_type, "rag")
            evidence = []
            fallback_used = False
            
            # Use web search and RAG tools
            try:
                if source in ("rag", "both"):
                    try:
                        docs = self.rag.retrieve(sub_question, k=RAG_TOP_K, ctx=ctx)
                        evidence.extend([d.get("content", "") for d in docs])
                    except Exception as e:
                        logger.warning(f"RAG failed: {e}")
                        docs = []
                        
                if source in ("web", "both"):
                    try:
                        results = self.web.search(sub_question, ctx=ctx)
                        evidence.extend([r.get("content", "") for r in results])
                    except BudgetExhaustedError:
                        raise
                    except Exception as e:
                        logger.warning(f"Web search failed: {e}")
                        
                if source == "rag" and len(docs) == 0:
                    try:
                        results = self.web.search(sub_question, ctx=ctx)
                        evidence.extend([r.get("content", "") for r in results])
                        fallback_used = True
                    except BudgetExhaustedError:
                        raise
                    except Exception as e:
                        logger.warning(f"Web fallback failed: {e}")

            except BudgetExhaustedError:
                raise
            except Exception as e:
                logger.error(f"Error during evidence gathering: {e}")
                
            meta["fallback_used"] = fallback_used
            
            if not evidence:
                meta["status"] = "error"
                return "NO_EVIDENCE", "error", fallback_used
                
            # Truncate evidence
            context = "\n".join(evidence)
            if len(context) > MAX_CONTEXT_CHARS:
                context = context[:MAX_CONTEXT_CHARS] + "..."
                
            prompt = (
                f"Answer the following question based on the provided context.\n"
                f"Context: {context}\n"
                f"Question: {sub_question}"
            )
            
            try:
                answer, _, _, _ = self.llm.invoke(
                    prompt=prompt,
                    max_tokens=RESEARCHER_MAX_TOKENS,
                    agent=agent_name,
                    ctx=ctx
                )
                meta["status"] = "success"
                return answer, "success", fallback_used
            except Exception as e:
                logger.error(f"LLM failed in researcher: {e}")
                meta["status"] = "error"
                return "NO_EVIDENCE", "error", fallback_used
