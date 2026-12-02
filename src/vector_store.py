"""LanceDB-backed vector store on S3 (with JSON fallback for tests/local).

Uses LanceDB when installed; otherwise persists the same schema via the
legacy embedding_index JSON helpers so CI stays dependency-light.
"""

from __future__ import annotations

import json
import logging
import os
import tempfile
from pathlib import Path
from typing import Any, Sequence

logger = logging.getLogger(__name__)

try:
    import lancedb  # type: ignore

    HAS_LANCEDB = True
except ImportError:  # pragma: no cover - optional dependency
    HAS_LANCEDB = False


TABLE_NAME = "job_embeddings"


def _job_id(row: dict[str, Any]) -> str:
    return str(row.get("job_id") or row.get("id") or "")



def _lance_table_names(db) -> set:
    """Table names across LanceDB versions (list_tables() replaces deprecated table_names())."""
    if hasattr(db, "list_tables"):
        listing = db.list_tables()
        return set(getattr(listing, "tables", listing))
    return set(db.table_names())

class VectorStore:
    """Upsert / search job embedding vectors."""

    def __init__(self, uri: str | None = None, table_name: str = TABLE_NAME):
        self.uri = (uri if uri is not None else os.environ.get("VECTOR_STORE_URI", "")).strip()
        self.table_name = table_name
        self._memory: dict[str, dict[str, Any]] = {}
        self._db = None
        self._table = None
        if self.uri and HAS_LANCEDB:
            try:
                self._db = lancedb.connect(self.uri)
                names = _lance_table_names(self._db)
                if self.table_name in names:
                    self._table = self._db.open_table(self.table_name)
                    self._hydrate_memory_from_table()
            except Exception as exc:  # pragma: no cover
                logger.warning("LanceDB connect failed (%s); using memory fallback", exc)
                self._db = None
                self._table = None

    def _hydrate_memory_from_table(self) -> None:
        if self._table is None:
            return
        try:
            df = self._table.to_pandas()
            for _, r in df.iterrows():
                jid = str(r.get("job_id") or "")
                vec = r.get("vector")
                if not jid or vec is None:
                    continue
                self._memory[jid] = {
                    "job_id": jid,
                    "vector": list(vec),
                    "model": str(r.get("model") or ""),
                    "provider": str(r.get("provider") or ""),
                    "text": str(r.get("text") or ""),
                }
        except Exception as exc:  # pragma: no cover
            logger.warning("LanceDB hydrate failed: %s", exc)

    @property
    def backend(self) -> str:
        if self._db is not None:
            return "lancedb"
        if self.uri.endswith(".json"):
            return "json"
        if self.uri.startswith("s3://"):
            return "json"  # S3 path without LanceDB package → caller uses embedding_index.json
        return "memory"

    def upsert(self, entries: Sequence[dict[str, Any]]) -> int:
        """Upsert rows shaped like {job_id, vector, model, provider, text?}."""
        count = 0
        for entry in entries:
            jid = _job_id(entry)
            if not jid or not entry.get("vector"):
                continue
            self._memory[jid] = {
                "job_id": jid,
                "vector": list(entry["vector"]),
                "model": entry.get("model", ""),
                "provider": entry.get("provider", ""),
                "text": entry.get("text", ""),
            }
            count += 1

        if self._db is not None and count:
            rows = list(self._memory.values())
            try:
                existing = _lance_table_names(self._db)
                if self.table_name in existing:
                    self._db.drop_table(self.table_name)
                self._table = self._db.create_table(self.table_name, data=rows, mode="overwrite")
            except Exception as exc:  # pragma: no cover
                logger.warning("LanceDB upsert failed: %s", exc)
        return count

    def vectors_by_id(self) -> dict[str, list[float]]:
        if not self._memory and self._table is not None:
            self._hydrate_memory_from_table()
        return {k: v["vector"] for k, v in self._memory.items()}

    def to_json_entries(self) -> list[dict[str, Any]]:
        if not self._memory and self._table is not None:
            self._hydrate_memory_from_table()
        return [
            {
                "job_id": e["job_id"],
                "vector": e["vector"],
                "model": e.get("model", ""),
                "provider": e.get("provider", ""),
            }
            for e in self._memory.values()
        ]

    def save_json(self, path: str | Path) -> None:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps({"version": 1, "backend": self.backend, "entries": self.to_json_entries()}),
            encoding="utf-8",
        )

    def load_json(self, path: str | Path) -> int:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
        entries = data.get("entries", data if isinstance(data, list) else [])
        return self.upsert(entries)

    def load_json_bytes(self, raw: bytes | str) -> int:
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        data = json.loads(raw)
        entries = data.get("entries", data if isinstance(data, list) else [])
        return self.upsert(entries)

    def search(self, query_vector: Sequence[float], top_k: int = 20) -> list[dict[str, Any]]:
        from embedding_index import cosine_similarity

        scored = []
        for jid, vec in self.vectors_by_id().items():
            scored.append(
                {
                    "job_id": jid,
                    "score": cosine_similarity(list(query_vector), list(vec)),
                }
            )
        scored.sort(key=lambda x: x["score"], reverse=True)
        return scored[:top_k]


def resolve_vector_entries(
    *,
    json_raw: bytes | str | None = None,
    uri: str | None = None,
) -> tuple[list[dict[str, Any]], str]:
    """Load embedding entries from LanceDB URI and/or JSON bytes.

    Preference: existing LanceDB table → JSON hydrate into LanceDB → JSON-only memory.
    Returns (entries, backend_label).
    """
    store = VectorStore(uri=uri)
    if store.vectors_by_id():
        return store.to_json_entries(), store.backend

    if json_raw is not None:
        store.load_json_bytes(json_raw)
        # Persist into LanceDB when URI is writable
        if store._db is not None and store._memory:
            store.upsert(list(store._memory.values()))
        return store.to_json_entries(), store.backend if store._db is not None else "json"

    return [], store.backend


def build_store_from_embedding_index(index: list[dict], uri: str | None = None) -> VectorStore:
    store = VectorStore(uri=uri)
    store.upsert(index)
    return store


def local_temp_store() -> VectorStore:
    """Ephemeral on-disk LanceDB (or memory) for tests."""
    if HAS_LANCEDB:
        tmp = tempfile.mkdtemp(prefix="dataforge-lancedb-")
        return VectorStore(uri=tmp)
    return VectorStore(uri="")
