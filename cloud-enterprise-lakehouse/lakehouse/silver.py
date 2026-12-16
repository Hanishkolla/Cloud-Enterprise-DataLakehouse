"""Silver layer: validate, clean, standardise, deduplicate and quarantine.

For each entity the declarative contract in ``silver_specs`` is compiled to a
DuckDB SQL pipeline over the Bronze Delta table:

    window (new Bronze rows)  ->  parse raw JSON fields  ->  clean/type
        ->  evaluate reject + warn rules
        ->  rejects: quarantine (with reason codes + original payload)
        ->  valid:   latest valid version per key  ->  Delta MERGE into Silver

Accounting identity (checked by ``reconcile``): every Bronze row in the
window is exactly one of *rejected*, *superseded duplicate*, or *applied*.

Incremental: only Bronze rows loaded after the stored watermark are read.
Idempotent: Silver and quarantine writes are MERGEs, so a crash-retry is safe.
"""
from __future__ import annotations

import logging
from typing import Any

from . import delta_io
from .config import LakehouseConfig
from .meta import MetaStore, utcnow
from .silver_specs import EntitySpec, SPECS

logger = logging.getLogger("lakehouse.silver")


def _one(con, sql: str) -> tuple:
    """First row of a query, fully consuming the result (DuckDB 2.x requirement)."""
    return con.execute(sql).fetchall()[0]


def _quote(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def _reason_list(rules, severity_cond: str = "") -> str:
    parts = [f"CASE WHEN ({rule.condition}) THEN {_quote(rule.code)} END" for rule in rules]
    return "list_filter([" + ", ".join(parts) + "], lambda x: x IS NOT NULL)" if parts else "[]::VARCHAR[]"


def build_flagged_sql(spec: EntitySpec, window: str, extra_fields: list[str]) -> str:
    """SQL creating the fully evaluated staging table for ``spec`` (all rows in the window)."""
    raw_cols = ",\n      ".join(
        f"NULLIF(trim(json_extract_string(_payload, '$.{f}')), '') AS r_{f}" for f in spec.raw_fields)
    typed_cols = ",\n      ".join(f"{c.expr} AS {c.name}" for c in spec.columns)
    if extra_fields:
        pairs = ", ".join(f"{_quote(f)}, json_extract_string(_payload, '$.{f}')" for f in extra_fields)
        extra = f"CAST(json_object({pairs}) AS VARCHAR)"
    else:
        extra = "CAST(NULL AS VARCHAR)"
    return f"""
    CREATE OR REPLACE TABLE flagged AS
    SELECT *,
      {_reason_list(spec.reject_rules)} AS _reject_reasons,
      {_reason_list(spec.warn_rules)} AS _dq_warnings,
      {extra} AS _extra_fields
    FROM (
      SELECT *,
      {typed_cols}
      FROM (
        SELECT _record_key, _run_id, _ingested_at, _source_file, _source_line, _bronze_loaded_at, _payload,
      {raw_cols}
        FROM bronze
        WHERE {window}
      )
    )
    """


def silver_select(spec: EntitySpec, run_id: str) -> str:
    """Latest *valid* version per key, shaped as the Silver table."""
    cols = ", ".join(c.name for c in spec.columns)
    return f"""
    SELECT {cols},
           _run_id AS _bronze_run_id, _ingested_at AS _bronze_ingested_at,
           _source_file, _source_line, _dq_warnings, _extra_fields,
           {_quote(run_id)}::VARCHAR AS _silver_run_id, now() AS _silver_updated_at
    FROM flagged
    WHERE cardinality(_reject_reasons) = 0
    QUALIFY row_number() OVER (PARTITION BY {spec.key}
            ORDER BY _ingested_at DESC, _run_id DESC, _source_file DESC, _source_line DESC) = 1
    """


def quarantine_select(entity: str, run_id: str) -> str:
    """Rejected rows with reason codes and the untouched original payload."""
    return f"""
    SELECT {_quote(entity)}::VARCHAR AS _entity, _record_key, _run_id AS _bronze_run_id,
           _ingested_at AS _bronze_ingested_at, _source_file, _source_line,
           array_to_string(_reject_reasons, ',') AS reject_codes,
           _reject_reasons AS reject_reasons, _payload,
           now() AS _quarantined_at, {_quote(run_id)}::VARCHAR AS _silver_run_id
    FROM flagged
    WHERE cardinality(_reject_reasons) > 0
    """


def process_entity(config: LakehouseConfig, meta: MetaStore, run_id: str, spec: EntitySpec,
                   full_refresh: bool = False) -> dict[str, Any]:
    started = utcnow()
    bronze_path = config.table_path("bronze", spec.name)
    silver_path = config.table_path("silver", spec.name)
    quarantine_path = config.table_path("quarantine", spec.name)
    result: dict[str, Any] = {"entity": spec.name, "rows_in": 0, "rejected": 0, "duplicates_removed": 0,
                              "applied": 0, "inserted": 0, "updated": 0, "warned": 0}
    if not delta_io.exists(bronze_path):
        meta.log_run(run_id, "silver", spec.name, "SKIPPED", started, error="no bronze table")
        return result
    con = delta_io.connect(config, f"silver_{spec.name}")
    try:
        delta_io.register(con, "bronze", bronze_path)
        watermark = None if full_refresh else meta.get_watermark(f"silver:{spec.name}")
        window = f"_bronze_loaded_at > TIMESTAMPTZ '{watermark}'" if watermark else "TRUE"
        rows_in, max_loaded = _one(con, f"SELECT count(*), max(_bronze_loaded_at) FROM bronze WHERE {window}")
        result["rows_in"] = rows_in
        if rows_in == 0:
            meta.log_run(run_id, "silver", spec.name, "SUCCESS", started, delta_version=delta_io.version(silver_path))
            return result

        # ---- schema drift versus the declared contract --------------------
        seen = {row[0] for row in con.execute(
            f"SELECT DISTINCT unnest(json_keys(_payload)) FROM bronze WHERE {window}").fetchall()}
        expected = set(spec.raw_fields)
        added, missing_cols = sorted(seen - expected), sorted(expected - seen)
        meta.log_drift(run_id, spec.name, added, missing_cols)
        if added or missing_cols:
            logger.warning("Schema drift in %s: new=%s missing=%s", spec.name, added, missing_cols)

        con.execute(build_flagged_sql(spec, window, added))

        # ---- rule hit statistics (feeds the data-quality engine) -----------
        hits: list[tuple[str, str, int]] = []
        for severity, column in (("REJECT", "_reject_reasons"), ("WARN", "_dq_warnings")):
            for code, count in con.execute(
                    f"SELECT code, count(*) FROM (SELECT unnest({column}) AS code FROM flagged "
                    f"{'WHERE cardinality(_reject_reasons) = 0' if severity == 'WARN' else ''}) GROUP BY code").fetchall():
                hits.append((code, severity, count))
        meta.log_rule_hits(run_id, spec.name, hits)

        valid_rows = _one(con, "SELECT count(*) FROM flagged WHERE cardinality(_reject_reasons) = 0")[0]
        rejected = rows_in - valid_rows
        result["warned"] = _one(
            con, "SELECT count(*) FROM flagged WHERE cardinality(_reject_reasons) = 0 AND cardinality(_dq_warnings) > 0")[0]

        # ---- quarantine (idempotent on bronze row identity) ----------------
        if rejected:
            reader = con.sql(quarantine_select(spec.name, run_id)).to_arrow_reader(config.batch_rows)
            delta_io.upsert(quarantine_path, reader, keys=["_source_file", "_source_line"])

        # ---- silver upsert -------------------------------------------------
        select_sql = silver_select(spec, run_id)
        applied = _one(con, f"SELECT count(*) FROM ({select_sql})")[0]
        metrics: dict[str, int] = {}
        if applied:
            reader = con.sql(select_sql).to_arrow_reader(config.batch_rows)
            metrics = delta_io.upsert(
                silver_path, reader, keys=[spec.key], merge_schema=True,
                update_predicate="s._bronze_ingested_at >= t._bronze_ingested_at")
        result.update(rejected=rejected, applied=applied, duplicates_removed=valid_rows - applied,
                      inserted=metrics.get("num_target_rows_inserted", 0),
                      updated=metrics.get("num_target_rows_updated", 0))
        # Watermark advances only after every write above succeeded.
        meta.set_watermark(f"silver:{spec.name}", max_loaded.isoformat())
        meta.log_run(run_id, "silver", spec.name, "SUCCESS", started, rows_in=rows_in, rows_out=applied,
                     rows_inserted=result["inserted"], rows_updated=result["updated"],
                     rows_duplicates_removed=result["duplicates_removed"], rows_rejected=rejected,
                     delta_version=delta_io.version(silver_path))
        logger.info("Silver %s: %s", spec.name, result)
        return result
    except Exception as exc:
        meta.log_run(run_id, "silver", spec.name, "FAILED", started, rows_in=result["rows_in"], error=str(exc)[:500])
        raise
    finally:
        con.close()


def run_all(config: LakehouseConfig, meta: MetaStore, run_id: str, entities: list[str] | None = None,
            full_refresh: bool = False) -> list[dict[str, Any]]:
    from .silver_specs import ENTITY_ORDER
    names = entities or ENTITY_ORDER
    return [process_entity(config, meta, run_id, SPECS[name], full_refresh) for name in names]
