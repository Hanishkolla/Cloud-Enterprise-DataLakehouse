"""SQLite-backed idempotency and checkpoint state."""
import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Any


class StateStore:
    """Per-record fingerprints and per-source checkpoints.

    One persistent connection is used (opening a connection per record capped
    throughput at ~2,400 records/s). Writes are batched: callers must call
    ``commit()`` after flushing the Bronze file (``IngestionPipeline`` does).
    """

    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(self.path)
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS ingested_records (
                source_name TEXT NOT NULL,
                record_key TEXT NOT NULL,
                payload_hash TEXT NOT NULL,
                first_seen_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                last_seen_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
                PRIMARY KEY (source_name, record_key)
            )
        """)
        self._conn.execute("""
            CREATE TABLE IF NOT EXISTS source_checkpoints (
                source_name TEXT PRIMARY KEY,
                checkpoint TEXT,
                updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
        """)
        self._conn.commit()

    def commit(self) -> None:
        self._conn.commit()

    def close(self) -> None:
        self._conn.commit()
        self._conn.close()

    @staticmethod
    def fingerprint(record: dict[str, Any]) -> str:
        encoded = json.dumps(record, sort_keys=True, default=str, separators=(",", ":"))
        return hashlib.sha256(encoded.encode("utf-8")).hexdigest()

    def is_unchanged(self, source: str, key: str, record: dict[str, Any]) -> bool:
        digest = self.fingerprint(record)
        row = self._conn.execute(
            "SELECT payload_hash FROM ingested_records WHERE source_name=? AND record_key=?",
            (source, str(key)),
        ).fetchone()
        if row and row[0] == digest:
            self._conn.execute(
                "UPDATE ingested_records SET last_seen_at=CURRENT_TIMESTAMP "
                "WHERE source_name=? AND record_key=?",
                (source, str(key)),
            )
            return True
        return False

    def mark_written(self, source: str, key: str, record: dict[str, Any]) -> None:
        # Called only after the corresponding JSONL line has been written.
        digest = self.fingerprint(record)
        self._conn.execute("""
            INSERT INTO ingested_records(source_name, record_key, payload_hash)
            VALUES (?, ?, ?)
            ON CONFLICT(source_name, record_key) DO UPDATE SET
                payload_hash=excluded.payload_hash,
                last_seen_at=CURRENT_TIMESTAMP
        """, (source, str(key), digest))

    def get_checkpoint(self, source: str) -> str | None:
        row = self._conn.execute(
            "SELECT checkpoint FROM source_checkpoints WHERE source_name=?", (source,)
        ).fetchone()
        return row[0] if row else None

    def set_checkpoint(self, source: str, checkpoint: str | None) -> None:
        self._conn.execute("""
            INSERT INTO source_checkpoints(source_name, checkpoint)
            VALUES (?, ?)
            ON CONFLICT(source_name) DO UPDATE SET
                checkpoint=excluded.checkpoint,
                updated_at=CURRENT_TIMESTAMP
        """, (source, checkpoint))
