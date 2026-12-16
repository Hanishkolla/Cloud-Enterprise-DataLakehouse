"""Bronze layer: land ingestion JSONL files as immutable Delta tables.

Bronze keeps the *original* record as a JSON string (``_payload``) plus
ingestion metadata, so any source schema change is absorbed without data loss
and Silver can re-derive everything. Rows are append-only and partitioned by
ingestion date.

Idempotency: every JSONL file is committed with a Delta transaction identifier
(``bronze_load:<source>:<file>``) in the *same* atomic commit as its data. A
re-run or crash-retry therefore never double-loads a file.
"""
from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

import pyarrow as pa

from . import delta_io
from .config import LakehouseConfig
from .meta import MetaStore, TS, utcnow

logger = logging.getLogger("lakehouse.bronze")

BRONZE_SCHEMA = pa.schema([
    ("_source", pa.string()), ("_record_key", pa.string()), ("_run_id", pa.string()),
    ("_ingested_at", TS), ("_source_file", pa.string()), ("_source_line", pa.int64()),
    ("_bronze_loaded_at", TS), ("_ingest_date", pa.string()), ("_payload", pa.string()),
])


def _parse_ts(value: str) -> datetime:
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _batches(path: Path, size: int) -> Iterator[list[tuple[int, dict[str, Any]]]]:
    batch: list[tuple[int, dict[str, Any]]] = []
    with path.open("r", encoding="utf-8") as handle:
        for line_no, line in enumerate(handle, start=1):
            line = line.strip()
            if not line:
                continue
            batch.append((line_no, json.loads(line)))
            if len(batch) >= size:
                yield batch
                batch = []
    if batch:
        yield batch


def list_sources(config: LakehouseConfig) -> list[str]:
    root = Path(config.ingestion_dir)
    return sorted(p.name for p in root.iterdir() if p.is_dir()) if root.exists() else []


def load_source(config: LakehouseConfig, meta: MetaStore, run_id: str, source: str) -> dict[str, int]:
    """Load every not-yet-loaded JSONL file for ``source`` into its Bronze table."""
    started = utcnow()
    table_path = config.table_path("bronze", source)
    files = sorted((Path(config.ingestion_dir) / source).glob("run=*.jsonl"))
    loaded_files = skipped_files = rows_loaded = 0
    try:
        for file in files:
            app_id = f"bronze_load:{source}:{file.name}"
            if delta_io.applied_transaction(table_path, app_id) is not None:
                skipped_files += 1
                continue
            # _bronze_loaded_at is monotonic across files: Silver uses it as its watermark.
            loaded_at = utcnow()
            counter = {"rows": 0}

            def arrow_batches(file=file, loaded_at=loaded_at, counter=counter):
                for batch in _batches(file, config.batch_rows):
                    records = []
                    for line_no, envelope in batch:
                        ingested = _parse_ts(envelope["_ingested_at"])
                        records.append({
                            "_source": envelope["_source"], "_record_key": str(envelope["_record_key"]),
                            "_run_id": envelope["_run_id"], "_ingested_at": ingested,
                            "_source_file": file.name, "_source_line": line_no,
                            "_bronze_loaded_at": loaded_at, "_ingest_date": ingested.date().isoformat(),
                            "_payload": json.dumps(envelope["data"], ensure_ascii=False, default=str),
                        })
                    counter["rows"] += len(records)
                    yield pa.RecordBatch.from_pylist(records, schema=BRONZE_SCHEMA)

            if file.stat().st_size == 0:
                continue
            # Streamed into ONE atomic Delta commit per file (bounded memory; data and
            # idempotency marker commit together).
            reader = pa.RecordBatchReader.from_batches(BRONZE_SCHEMA, arrow_batches())
            delta_io.write(table_path, reader, mode="append", partition_by=["_ingest_date"], app_id=app_id)
            n = counter["rows"]
            loaded_files += 1
            rows_loaded += n
            logger.info("Bronze %s: loaded %s (%d rows)", source, file.name, n)
    except Exception as exc:
        meta.log_run(run_id, "bronze", source, "FAILED", started, rows_in=rows_loaded, error=str(exc)[:500])
        raise
    meta.log_run(run_id, "bronze", source, "SUCCESS", started, rows_in=rows_loaded, rows_out=rows_loaded,
                 rows_inserted=rows_loaded, delta_version=delta_io.version(table_path))
    return {"files_loaded": loaded_files, "files_skipped": skipped_files, "rows_loaded": rows_loaded}
