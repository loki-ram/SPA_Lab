import time
import logging
from typing import Tuple, Dict, Any
import groq
from ..config import (
    GROQ_API_KEY, GROQ_MODEL, LLM_TIMEOUT_S, LLM_MAX_RETRIES,
    GROQ_MAX_RPM, GROQ_TPM_BUDGET
)
from ..telemetry.instrument import instrument_stage, TracingContext

logger = logging.getLogger(__name__)

class RateLimitError(Exception):
    pass

class LLMTool:
    def __init__(self):
        self.client = groq.Groq(api_key=GROQ_API_KEY) if GROQ_API_KEY else None
        self.rpm_window: list[float] = []
        self.tpm_window: list[Tuple[float, int]] = []

    def _check_rate_limits(self, estimated_tokens: int = 1000):
        now = time.time()
        # Sliding window 60s
        self.rpm_window = [t for t in self.rpm_window if now - t < 60]
        self.tpm_window = [(t, v) for t, v in self.tpm_window if now - t < 60]

        if len(self.rpm_window) >= GROQ_MAX_RPM:
            raise RateLimitError(f"Local RPM limit reached ({GROQ_MAX_RPM}/min)")

        current_tpm = sum(v for _, v in self.tpm_window)
        if current_tpm + estimated_tokens > GROQ_TPM_BUDGET:
            raise RateLimitError(f"Local TPM limit reached ({current_tpm}+{estimated_tokens} > {GROQ_TPM_BUDGET})")

    def _record_usage(self, total_tokens: int):
        now = time.time()
        self.rpm_window.append(now)
        self.tpm_window.append((now, total_tokens))

    def invoke(self, prompt: str, max_tokens: int, agent: str, ctx: TracingContext) -> Tuple[str, int, int, int]:
        with instrument_stage(stage="llm_invocation", agent=agent, ctx=ctx) as meta:
            meta["model"] = GROQ_MODEL
            
            if not self.client:
                raise ValueError("GROQ_API_KEY is missing")

            self._check_rate_limits(max_tokens)

            retries = 0
            backoff = 0.5
            
            while retries <= LLM_MAX_RETRIES:
                try:
                    response = self.client.chat.completions.create(
                        model=GROQ_MODEL,
                        messages=[{"role": "user", "content": prompt}],
                        max_tokens=max_tokens,
                        timeout=LLM_TIMEOUT_S
                    )
                    
                    content = response.choices[0].message.content or ""
                    usage = response.usage
                    
                    in_tok = usage.prompt_tokens if usage else 0
                    out_tok = usage.completion_tokens if usage else 0
                    tot_tok = usage.total_tokens if usage else 0
                    
                    self._record_usage(tot_tok)
                    
                    meta["input_tokens"] = in_tok
                    meta["output_tokens"] = out_tok
                    meta["total_tokens"] = tot_tok
                    meta["retry_count"] = retries
                    
                    return content, in_tok, out_tok, tot_tok

                except groq.RateLimitError as e:
                    retries += 1
                    meta["retry_count"] = retries
                    if retries > LLM_MAX_RETRIES:
                        raise
                    
                    # Try to parse retry-after from error message if available, else fallback
                    retry_after = backoff
                    try:
                        if hasattr(e, 'response') and e.response is not None:
                            hdr = e.response.headers.get("retry-after")
                            if hdr:
                                retry_after = float(hdr)
                    except:
                        pass
                        
                    logger.warning(f"Groq 429 RateLimitError, retrying in {retry_after}s...")
                    time.sleep(retry_after)
                    backoff *= 2
                    
                except (groq.APITimeoutError, groq.InternalServerError) as e:
                    retries += 1
                    meta["retry_count"] = retries
                    if retries > LLM_MAX_RETRIES:
                        raise
                    
                    logger.warning(f"Groq API Error ({type(e).__name__}), retrying in {backoff}s...")
                    time.sleep(backoff)
                    backoff *= 2
                    
            raise Exception("LLM_MAX_RETRIES exceeded")
