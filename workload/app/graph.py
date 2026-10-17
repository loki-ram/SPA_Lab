import logging
from typing import TypedDict, Optional, List, Dict
from langgraph.graph import StateGraph, END
import concurrent.futures

from .telemetry.instrument import instrument_workflow, TracingContext
from .tools.llm import LLMTool
from .tools.web_search import WebSearchTool
from .tools.rag import RAGTool
from .agents.planner import PlannerAgent
from .agents.researcher import ResearcherAgent
from .agents.reviewer import ReviewerAgent

logger = logging.getLogger(__name__)

class WorkflowState(TypedDict):
    query: str
    task_type: str
    ctx: TracingContext
    sub_questions: List[str]
    results: List[str]
    final_answer: str
    status: str

class WorkflowOrchestrator:
    def __init__(self, llm: LLMTool, web: WebSearchTool, rag: RAGTool):
        self.planner = PlannerAgent(llm)
        self.researcher = ResearcherAgent(llm, web, rag)
        self.reviewer = ReviewerAgent(llm)
        
        builder = StateGraph(WorkflowState)
        builder.add_node("plan", self.plan_node)
        builder.add_node("research", self.research_node)
        builder.add_node("review", self.review_node)
        
        builder.set_entry_point("plan")
        builder.add_conditional_edges("plan", self.plan_edges, {"research": "research", "complete": END})
        builder.add_edge("research", "review")
        builder.add_edge("review", END)
        
        self.graph = builder.compile()

    def plan_node(self, state: WorkflowState) -> Dict:
        sub_qs, status = self.planner.plan(state["query"], state["task_type"], state["ctx"])
        return {"sub_questions": sub_qs, "status": status}
        
    def plan_edges(self, state: WorkflowState) -> str:
        if state["status"] == "error":
            return "complete"
        return "research"
        
    def research_node(self, state: WorkflowState) -> Dict:
        subs = state["sub_questions"]
        ctx = state["ctx"]
        task_type = state["task_type"]
        
        if len(subs) < 2:
            subs = subs + [""] * (2 - len(subs))
            
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as executor:
            f1 = executor.submit(self.researcher.research, subs[0], task_type, "researcher_1", ctx)
            f2 = executor.submit(self.researcher.research, subs[1], task_type, "researcher_2", ctx)
            
            # Allow BudgetExhaustedError to propagate
            res1, st1, _ = f1.result()
            res2, st2, _ = f2.result()
            
        status = "success"
        if st1 == "error" and st2 == "error":
            status = "error"
        
        return {"results": [res1, res2], "status": status}
        
    def review_node(self, state: WorkflowState) -> Dict:
        res1 = state["results"][0] if len(state["results"]) > 0 else "NO_EVIDENCE"
        res2 = state["results"][1] if len(state["results"]) > 1 else "NO_EVIDENCE"
        ans, status = self.reviewer.review(res1, res2, state["ctx"])
        
        if state["status"] == "error" and status != "error":
            # if researchers both failed, but reviewer somehow succeeded, it's degraded at best
            pass
            
        return {"final_answer": ans, "status": status}

    def run(self, query: str, task_type: str, ctx: TracingContext) -> str:
        with instrument_workflow(ctx) as meta:
            try:
                state = self.graph.invoke({
                    "query": query,
                    "task_type": task_type,
                    "ctx": ctx,
                    "sub_questions": [],
                    "results": [],
                    "final_answer": "",
                    "status": "success"
                })
                meta["status"] = state.get("status", "error")
                return state.get("final_answer", "")
            except Exception as e:
                meta["status"] = "error"
                raise
