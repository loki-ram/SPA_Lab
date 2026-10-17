"""Ingest the local knowledge base into the Chroma collection used by RAG."""

import argparse
import hashlib
import os
import re
from pathlib import Path
from typing import Iterator

import chromadb
from chromadb.config import Settings
from dotenv import load_dotenv
from pypdf import PdfReader
from sentence_transformers import SentenceTransformer


SUPPORTED_SUFFIXES = {".md", ".pdf", ".txt"}
COLLECTION_NAME = "knowledge_base"
CHUNK_SIZE = 1200
CHUNK_OVERLAP = 200
EMBED_BATCH_SIZE = 32


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _chunks(text: str) -> Iterator[str]:
    """Yield chunks with overlap so context is not lost at chunk boundaries."""
    normalized = re.sub(r"\s+", " ", text).strip()
    if not normalized:
        return

    start = 0
    while start < len(normalized):
        end = min(start + CHUNK_SIZE, len(normalized))
        if end < len(normalized):
            boundary = normalized.rfind(" ", start, end)
            if boundary > start + CHUNK_SIZE // 2:
                end = boundary
        chunk = normalized[start:end].strip()
        if chunk:
            yield chunk
        if end >= len(normalized):
            break
        start = max(start + 1, end - CHUNK_OVERLAP)


def _load_documents(kb_dir: Path) -> Iterator[tuple[str, int, str]]:
    for path in sorted(kb_dir.rglob("*")):
        if not path.is_file() or path.suffix.lower() not in SUPPORTED_SUFFIXES:
            continue

        if path.suffix.lower() == ".pdf":
            reader = PdfReader(str(path))
            for page_number, page in enumerate(reader.pages, start=1):
                text = page.extract_text() or ""
                for chunk in _chunks(text):
                    yield path.name, page_number, chunk
        else:
            text = path.read_text(encoding="utf-8", errors="replace")
            for chunk in _chunks(text):
                yield path.name, 0, chunk


def _document_id(source: str, page: int, chunk: str) -> str:
    value = f"{source}:{page}:{chunk}".encode("utf-8")
    return hashlib.sha256(value).hexdigest()[:32]


def ingest(reset: bool = False) -> int:
    root = _project_root()
    load_dotenv(root / ".env")
    kb_dir = root / "workload" / "kb"
    persist_dir = Path(os.getenv("CHROMA_PERSIST_DIR", "workload/chroma_db"))
    if not persist_dir.is_absolute():
        persist_dir = root / persist_dir
    model_name = os.getenv(
        "EMBEDDING_MODEL", "sentence-transformers/all-MiniLM-L6-v2"
    )

    documents = list(_load_documents(kb_dir))
    if not documents:
        raise FileNotFoundError(f"No supported documents found in {kb_dir}")

    client = chromadb.PersistentClient(
        path=str(persist_dir),
        settings=Settings(anonymized_telemetry=False),
    )
    if reset:
        collection_names = {
            item.name for item in client.list_collections()
        }
        if COLLECTION_NAME in collection_names:
            client.delete_collection(COLLECTION_NAME)
    collection = client.get_or_create_collection(name=COLLECTION_NAME)
    model = SentenceTransformer(model_name)

    for offset in range(0, len(documents), EMBED_BATCH_SIZE):
        batch = documents[offset : offset + EMBED_BATCH_SIZE]
        texts = [item[2] for item in batch]
        embeddings = model.encode(
            texts, batch_size=EMBED_BATCH_SIZE, show_progress_bar=False
        ).tolist()
        collection.upsert(
            ids=[_document_id(source, page, text) for source, page, text in batch],
            documents=texts,
            embeddings=embeddings,
            metadatas=[
                {"source_file": source, "page": page}
                for source, page, _ in batch
            ],
        )

    print(
        f"Ingested {len(documents)} chunks from {kb_dir} into "
        f"{persist_dir} ({COLLECTION_NAME})."
    )
    return len(documents)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--reset",
        action="store_true",
        help="Delete the existing collection before ingesting.",
    )
    ingest(reset=parser.parse_args().reset)
