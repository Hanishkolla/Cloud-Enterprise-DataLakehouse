"""Thin, tested helpers over delta-rs (``deltalake``) and DuckDB.

Delta Lake gives ACID commits, MERGE, time travel and schema evolution on
plain Parquet files, with no JVM. Tables written here are standard Delta
tables that Spark/Databricks can read in Milestone 5 and on the cloud.
"""
from __future__ import annotations

import logging
from pathlib import Path
from typing import Any, Iterable

import duckdb
import pyarrow as pa
from deltalake import CommitProperties, DeltaTable, Transaction, write_deltalake

from .config import LakehouseConfig

logger = logging.getLogger("lakehouse.delta")


def connect(config: LakehouseConfig, name: str = "work") -> duckdb.DuckDBPyConnection:
    """DuckDB connection with bounded memory, spill-to-disk and UTC semantics.

    Uses an on-disk scratch database so intermediate tables can exceed RAM.
    """
    scratch = Path(config.tmp_dir) / f"{name}.duckdb"
    scratch.unlink(missing_ok=True)
    (Path(str(scratch) + ".wal")).unlink(missing_ok=True)
    con = duckdb.connect(str(scratch))
    con.execute(f"SET memory_limit='{config.memory_limit}'")
    con.execute(f"SET threads={int(config.threads)}")
    con.execute(f"SET temp_directory='{Path(config.tmp_dir) / 'spill'}'")
    con.execute("SET TimeZone='UTC'")
    con.execute("SET preserve_insertion_order=false")
    return con


def cleanup(config: LakehouseConfig) -> None:
    """Delete DuckDB scratch/spill files (they can be hundreds of MB after a large run)."""
    import shutil
    shutil.rmtree(Path(config.lake_dir) / "_tmp", ignore_errors=True)


def exists(path: str) -> bool:
    return DeltaTable.is_deltatable(str(path))


def register(con: duckdb.DuckDBPyConnection, view: str, path: str, version: int | None = None) -> None:
    """Expose a Delta table (optionally at a historical version) to DuckDB SQL.

    The view reads exactly the *active* Parquet files of the requested Delta
    snapshot with DuckDB's native Parquet scanner. (Scanning through a PyArrow
    dataset breaks string filter pushdown on files written by delta-rs MERGE,
    whose embedded Arrow schema uses ``string_view``.)

    * ``hive_types_autocast=false`` keeps partition values as strings, as Delta stores them.
    * ``union_by_name`` makes files written before a schema-evolution step read as NULL
      for the newer columns.
    """
    table = DeltaTable(str(path), version=version) if version is not None else DeltaTable(str(path))
    files = table.file_uris()
    if not files:  # empty table: nothing to scan, expose the (empty) typed dataset
        con.register(view, table.to_pyarrow_dataset())
        return
    listing = ", ".join("'" + f.replace("'", "''") + "'" for f in files)
    con.execute(
        f"CREATE OR REPLACE VIEW {view} AS SELECT * FROM read_parquet([{listing}], "
        f"hive_partitioning=true, hive_types_autocast=false, union_by_name=true)")


def version(path: str) -> int | None:
    return DeltaTable(str(path)).version() if exists(path) else None


def row_count(path: str) -> int:
    if not exists(path):
        return 0
    return DeltaTable(str(path)).to_pyarrow_dataset().count_rows()


def history(path: str, limit: int | None = None) -> list[dict[str, Any]]:
    entries = DeltaTable(str(path)).history(limit)
    return [{"version": e.get("version"), "operation": e.get("operation"),
             "timestamp_ms": e.get("timestamp"), "metrics": e.get("operationMetrics")}
            for e in entries]


def schema_names(path: str) -> list[str]:
    return [f.name for f in DeltaTable(str(path)).to_pyarrow_dataset().schema]


def write(path: str, data: Any, mode: str = "append", partition_by: list[str] | None = None,
          schema_mode: str | None = None, predicate: str | None = None,
          app_id: str | None = None, app_version: int = 1) -> None:
    """Write Arrow data. ``app_id`` makes the commit idempotent (Delta txn identifier)."""
    kwargs: dict[str, Any] = {"mode": mode}
    if partition_by and not exists(path):
        kwargs["partition_by"] = partition_by
    if schema_mode:
        kwargs["schema_mode"] = schema_mode
    if predicate:
        kwargs["predicate"] = predicate
    if app_id:
        kwargs["commit_properties"] = CommitProperties(
            app_transactions=[Transaction(app_id=app_id, version=app_version)])
    write_deltalake(str(path), data, **kwargs)


def applied_transaction(path: str, app_id: str) -> int | None:
    """Last committed version of an idempotent-write identifier, or None."""
    if not exists(path):
        return None
    return DeltaTable(str(path)).transaction_version(app_id)


def upsert(path: str, source: Any, keys: Iterable[str], partition_by: list[str] | None = None,
           update_predicate: str | None = None, merge_schema: bool = False,
           exclude_update_cols: Iterable[str] = ()) -> dict[str, int]:
    """MERGE ``source`` into ``path`` on ``keys`` (insert new, update matched).

    Creates the table on first use. ``source`` must have unique keys.
    Returns Delta's merge metrics (inserted / updated row counts).
    """
    if not exists(path):
        write(path, source, mode="append", partition_by=partition_by)  # streams readers
        return {"num_target_rows_inserted": row_count(path), "num_target_rows_updated": 0}
    dt = DeltaTable(str(path))
    predicate = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    merger = dt.merge(source=source, predicate=predicate, source_alias="s", target_alias="t",
                      merge_schema=merge_schema)
    exclude = set(exclude_update_cols)
    if exclude:
        cols = [f.name for f in dt.to_pyarrow_dataset().schema if f.name not in exclude]
        merger = merger.when_matched_update({c: f"s.{c}" for c in cols}, predicate=update_predicate)
    else:
        merger = merger.when_matched_update_all(predicate=update_predicate)
    result = merger.when_not_matched_insert_all().execute()
    return {k: int(v) for k, v in result.items() if isinstance(v, (int, float))}


def optimize(path: str) -> dict[str, Any]:
    """Compact small files produced by incremental commits."""
    return dict(DeltaTable(str(path)).optimize.compact())
