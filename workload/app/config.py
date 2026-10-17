import os
from dotenv import load_dotenv

load_dotenv()

GROQ_API_KEY = os.getenv("GROQ_API_KEY", "")
GROQ_MODEL = os.getenv("GROQ_MODEL", "openai/gpt-oss-120b")
GROQ_MAX_RPM = int(os.getenv("GROQ_MAX_RPM", "30"))
GROQ_TPM_BUDGET = int(os.getenv("GROQ_TPM_BUDGET", "100000"))
LLM_TIMEOUT_S = int(os.getenv("LLM_TIMEOUT_S", "10"))
LLM_MAX_RETRIES = int(os.getenv("LLM_MAX_RETRIES", "2"))
DAILY_TOKEN_BUDGET = int(os.getenv("DAILY_TOKEN_BUDGET", "1000000"))

TAVILY_API_KEY = os.getenv("TAVILY_API_KEY", "")
TAVILY_CACHE = os.getenv("TAVILY_CACHE", "true").lower() == "true"
TAVILY_MONTHLY_CAP = int(os.getenv("TAVILY_MONTHLY_CAP", "1000"))
TAVILY_DAILY_CAP = int(os.getenv("TAVILY_DAILY_CAP", "100"))
WEB_TIMEOUT_S = int(os.getenv("WEB_TIMEOUT_S", "5"))
WEB_MAX_RESULTS = int(os.getenv("WEB_MAX_RESULTS", "2"))

RAG_TOP_K = int(os.getenv("RAG_TOP_K", "3"))
MAX_CONTEXT_CHARS = int(os.getenv("MAX_CONTEXT_CHARS", "1500"))
CHROMA_PERSIST_DIR = os.getenv("CHROMA_PERSIST_DIR", ".chroma")
EMBEDDING_MODEL = os.getenv("EMBEDDING_MODEL", "all-MiniLM-L6-v2")

TELEMETRY_ENABLED = os.getenv("TELEMETRY_ENABLED", "true").lower() == "true"
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
ES_HOST = os.getenv("ES_HOST", "http://localhost:9200")

PLANNER_MAX_TOKENS = int(os.getenv("PLANNER_MAX_TOKENS", "100"))
RESEARCHER_MAX_TOKENS = int(os.getenv("RESEARCHER_MAX_TOKENS", "150"))
REVIEWER_MAX_TOKENS = int(os.getenv("REVIEWER_MAX_TOKENS", "250"))

METRICS_WINDOW_SEC = int(os.getenv("METRICS_WINDOW_SEC", "60"))
THRESHOLDS_FILE = os.getenv("THRESHOLDS_FILE", "config/thresholds.yaml")

TASK_TYPE_SOURCE_MAPPING = {
    "simple_qa": "rag",
    "technical_research": "rag",
    "current_events": "web",
    "hybrid_research": "both",
}
