import os
import logging
from typing import List, Dict, Any
import chromadb
from chromadb.config import Settings
from sentence_transformers import SentenceTransformer
from ..config import CHROMA_PERSIST_DIR, EMBEDDING_MODEL, RAG_TOP_K
from ..telemetry.instrument import instrument_stage, TracingContext

logger = logging.getLogger(__name__)

class RAGTool:
    def __init__(self):
        self.persist_dir = os.path.abspath(CHROMA_PERSIST_DIR)
        try:
            self.client = chromadb.PersistentClient(
                path=self.persist_dir,
                settings=Settings(anonymized_telemetry=False),
            )
            self.collection = self.client.get_or_create_collection(name="knowledge_base")
            self.embedding_model = SentenceTransformer(EMBEDDING_MODEL)
        except Exception as e:
            logger.error(f"Failed to initialize ChromaDB/SentenceTransformer: {e}")
            self.client = None

    def retrieve(self, query: str, k: int, ctx: TracingContext) -> List[Dict[str, Any]]:
        with instrument_stage(stage="retrieval", agent="researcher", ctx=ctx) as meta:
            if not self.client:
                raise ValueError("RAGTool not properly initialized")

            k = k or RAG_TOP_K
            query_embedding = self.embedding_model.encode(query).tolist()
            
            results = self.collection.query(
                query_embeddings=[query_embedding],
                n_results=k
            )
            
            docs = []
            if results and results.get("documents") and len(results["documents"]) > 0:
                documents = results["documents"][0]
                metadatas = results["metadatas"][0] if results.get("metadatas") else [{}] * len(documents)
                
                for doc, m_data in zip(documents, metadatas):
                    docs.append({
                        "content": doc,
                        "source": m_data.get("source_file", "unknown"),
                        "page": m_data.get("page", 0)
                    })
                    
            meta["retrieval_count"] = len(docs)
            meta["retrieval_source"] = "rag"
            return docs
