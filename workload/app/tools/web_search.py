import os
import json
import time
import hashlib
from datetime import datetime
from typing import List, Dict, Any
from tavily import TavilyClient
import logging
from ..config import (
    TAVILY_API_KEY, TAVILY_CACHE, TAVILY_MONTHLY_CAP,
    TAVILY_DAILY_CAP, WEB_TIMEOUT_S, WEB_MAX_RESULTS
)
from ..telemetry.instrument import instrument_stage, TracingContext

logger = logging.getLogger(__name__)

class BudgetExhaustedError(Exception):
    pass

class WebSearchTool:
    def __init__(self):
        self.client = TavilyClient(api_key=TAVILY_API_KEY) if TAVILY_API_KEY else None
        self.state_file = os.path.join(os.getcwd(), ".state", "tavily_usage.json")
        self.cache_dir = os.path.join(os.getcwd(), ".cache", "tavily")
        self._ensure_dirs()
        self._load_usage()

    def _ensure_dirs(self):
        os.makedirs(os.path.dirname(self.state_file), exist_ok=True)
        if TAVILY_CACHE:
            os.makedirs(self.cache_dir, exist_ok=True)

    def _load_usage(self):
        if os.path.exists(self.state_file):
            try:
                with open(self.state_file, "r") as f:
                    data = json.load(f)
                    self.daily_count = data.get("daily_count", 0)
                    self.monthly_count = data.get("monthly_count", 0)
                    self.last_day = data.get("last_day", "")
                    self.last_month = data.get("last_month", "")
            except Exception:
                self._reset_usage()
        else:
            self._reset_usage()

    def _reset_usage(self):
        self.daily_count = 0
        self.monthly_count = 0
        self.last_day = datetime.now().strftime("%Y-%m-%d")
        self.last_month = datetime.now().strftime("%Y-%m")
        self._save_usage()

    def _save_usage(self):
        data = {
            "daily_count": self.daily_count,
            "monthly_count": self.monthly_count,
            "last_day": self.last_day,
            "last_month": self.last_month
        }
        try:
            with open(self.state_file, "w") as f:
                json.dump(data, f)
        except Exception as e:
            logger.error(f"Failed to save Tavily usage: {e}")

    def _check_and_update_budget(self):
        today = datetime.now().strftime("%Y-%m-%d")
        this_month = datetime.now().strftime("%Y-%m")
        
        if today != self.last_day:
            self.daily_count = 0
            self.last_day = today
        if this_month != self.last_month:
            self.monthly_count = 0
            self.last_month = this_month
            
        if self.daily_count >= TAVILY_DAILY_CAP:
            raise BudgetExhaustedError("Tavily daily cap reached")
        if self.monthly_count >= TAVILY_MONTHLY_CAP:
            raise BudgetExhaustedError("Tavily monthly cap reached")
            
        self.daily_count += 1
        self.monthly_count += 1
        self._save_usage()

    def _get_cache(self, query: str) -> List[Dict[str, Any]]:
        if not TAVILY_CACHE:
            return None
        h = hashlib.sha256(query.lower().strip().encode('utf-8')).hexdigest()
        cache_path = os.path.join(self.cache_dir, f"{h}.json")
        if os.path.exists(cache_path):
            try:
                with open(cache_path, "r") as f:
                    return json.load(f)
            except Exception:
                return None
        return None

    def _set_cache(self, query: str, results: List[Dict[str, Any]]):
        if not TAVILY_CACHE:
            return
        h = hashlib.sha256(query.lower().strip().encode('utf-8')).hexdigest()
        cache_path = os.path.join(self.cache_dir, f"{h}.json")
        try:
            with open(cache_path, "w") as f:
                json.dump(results, f)
        except Exception as e:
            logger.error(f"Failed to cache search results: {e}")

    def search(self, query: str, ctx: TracingContext) -> List[Dict[str, Any]]:
        with instrument_stage(stage="web_search", agent="researcher", ctx=ctx) as meta:
            cached = self._get_cache(query)
            if cached is not None:
                meta["retrieval_count"] = len(cached)
                meta["retrieval_source"] = "web_cache"
                return cached

            if not self.client:
                raise ValueError("TAVILY_API_KEY is missing")

            self._check_and_update_budget()

            try:
                response = self.client.search(
                    query=query,
                    search_depth="basic",
                    max_results=WEB_MAX_RESULTS
                )
                results = response.get("results", [])
                
                # Format to common schema if needed, but we can just use tavily's dict
                formatted_results = [{"title": r.get("title", ""), "content": r.get("content", ""), "url": r.get("url", "")} for r in results]
                
                self._set_cache(query, formatted_results)
                meta["retrieval_count"] = len(formatted_results)
                meta["retrieval_source"] = "web"
                return formatted_results
            except Exception as e:
                # Need to surface BudgetExhaustedError so runner can catch it
                if isinstance(e, BudgetExhaustedError):
                    raise
                raise
