"""Operational metadata stored as Delta tables (queryable by BI/observability).

* ``layer_runs``     one row per (run, layer, entity): counts, timing, status
* ``watermarks``     incremental-processing high-water marks
* ``schema_drift``   columns that appeared/disappeared versus the Silver contract
* ``table_snapshots`` Delta version + row count of every table per snapshot
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa

from . import delta_io
from .config import LakehouseConfig

TS = pa.timestamp("us", tz="UTC")

RUN_SCHEMA = pa.schema([
    ("run_id", pa.string()), ("layer", pa.string()), ("entity", pa.string()),
    ("status", pa.string()), ("rows_in", pa.int64()), ("rows_out", pa.int64()),
    ("rows_inserted", pa.int64()), ("rows_updated", pa.int64()),
    ("rows_duplicates_removed", pa.int64()), ("rows_rejected", pa.int64()),
    ("started_at", TS), ("finished_at", TS), ("duration_seconds", pa.float64()),
    ("delta_version", pa.int64()), ("error", pa.string()),
])
DRIFT_SCHEMA = pa.schema([
    ("run_id", pa.string()), ("entity", pa.string()), ("change", pa.string()),
    ("column_name", pa.string()), ("detected_at", TS),
])
SNAPSHOT_SCHEMA = pa.schema([
    ("snapshot_id", pa.string()), ("captured_at", TS), ("layer", pa.string()),
    ("table_name", pa.string()), ("delta_version", pa.int64()), ("row_count", pa.int64()),
])
RULE_HITS_SCHEMA = pa.schema([
    ("run_id", pa.string()), ("entity", pa.string()), ("rule_code", pa.string()),
    ("severity", pa.string()), ("hit_count", pa.int64()), ("recorded_at", TS),
])
WATERMARK_SCHEMA = pa.schema([("key", pa.string()), ("value", pa.string()), ("updated_at", TS)])


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


class MetaStore:
    def __init__(self, config: LakehouseConfig):
        self.config = config

    def _path(self, name: str) -> str:
        return self.config.table_path("_meta", name)

    # ---- watermarks -------------------------------------------------
    def get_watermark(self, key: str) -> str | None:
        path = self._path("watermarks")
        if not delta_io.exists(path):
            return None
        table = delta_io.DeltaTable(path).to_pyarrow_dataset().to_table(filter=None)
        for row in table.to_pylist():
            if row["key"] == key:
                return row["value"]
        return None

    def set_watermark(self, key: str, value: str) -> None:
        table = pa.Table.from_pylist([{"key": key, "value": value, "updated_at": utcnow()}],
                                     schema=WATERMARK_SCHEMA)
        delta_io.upsert(self._path("watermarks"), table, keys=["key"])

    # ---- run log ------------------------------------------------------
    def log_run(self, run_id: str, layer: str, entity: str, status: str, started: datetime,
                rows_in: int = 0, rows_out: int = 0, rows_inserted: int = 0, rows_updated: int = 0,
                rows_duplicates_removed: int = 0, rows_rejected: int = 0,
                delta_version: int | None = None, error: str | None = None) -> None:
        finished = utcnow()
        record = {
            "run_id": run_id, "layer": layer, "entity": entity, "status": status,
            "rows_in": rows_in, "rows_out": rows_out, "rows_inserted": rows_inserted,
            "rows_updated": rows_updated, "rows_duplicates_removed": rows_duplicates_removed,
            "rows_rejected": rows_rejected, "started_at": started, "finished_at": finished,
            "duration_seconds": round((finished - started).total_seconds(), 4),
            "delta_version": delta_version, "error": error,
        }
        delta_io.write(self._path("layer_runs"), pa.Table.from_pylist([record], schema=RUN_SCHEMA))

    def runs(self) -> list[dict[str, Any]]:
        path = self._path("layer_runs")
        if not delta_io.exists(path):
            return []
        return delta_io.DeltaTable(path).to_pyarrow_dataset().to_table().to_pylist()

    # ---- validation rule hits ------------------------------------------
    def log_rule_hits(self, run_id: str, entity: str, hits: list[tuple[str, str, int]]) -> None:
        """hits: (rule_code, severity REJECT|WARN, count). Feeds the Milestone 7 DQ engine."""
        now = utcnow()
        rows = [{"run_id": run_id, "entity": entity, "rule_code": code, "severity": sev,
                 "hit_count": int(n), "recorded_at": now} for code, sev, n in hits if n]
        if rows:
            delta_io.write(self._path("rule_hits"), pa.Table.from_pylist(rows, schema=RULE_HITS_SCHEMA))

    # ---- schema drift --------------------------------------------------
    def log_drift(self, run_id: str, entity: str, added: list[str], missing: list[str]) -> None:
        now = utcnow()
        rows = [{"run_id": run_id, "entity": entity, "change": "NEW_COLUMN", "column_name": c,
                 "detected_at": now} for c in sorted(added)]
        rows += [{"run_id": run_id, "entity": entity, "change": "MISSING_COLUMN", "column_name": c,
                  "detected_at": now} for c in sorted(missing)]
        if rows:
            delta_io.write(self._path("schema_drift"), pa.Table.from_pylist(rows, schema=DRIFT_SCHEMA))

    # ---- snapshots ------------------------------------------------------
    def snapshot(self) -> list[dict[str, Any]]:
        """Record Delta version + row count of every table (historical snapshot)."""
        now = utcnow()
        snapshot_id = now.strftime("%Y%m%dT%H%M%S%fZ")
        rows = []
        root = Path(self.config.lake_dir)
        for layer in ("bronze", "silver", "quarantine", "gold"):
            layer_dir = root / layer
            if not layer_dir.exists():
                continue
            for table_dir in sorted(p for p in layer_dir.iterdir() if p.is_dir()):
                path = str(table_dir)
                if delta_io.exists(path):
                    rows.append({"snapshot_id": snapshot_id, "captured_at": now, "layer": layer,
                                 "table_name": table_dir.name, "delta_version": delta_io.version(path),
                                 "row_count": delta_io.row_count(path)})
        if rows:
            delta_io.write(self._path("table_snapshots"), pa.Table.from_pylist(rows, schema=SNAPSHOT_SCHEMA))
        return rows
