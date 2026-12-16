"""Gold dimensions with Slowly Changing Dimension handling.

* ``dim_date``       generated calendar (India fiscal year Apr-Mar)
* ``dim_location``   SCD Type 1 (attributes overwritten in place)
* ``dim_customers``  Type 2 on segment/location/active flag, Type 1 on name/contact
* ``dim_products``   Type 2 on category/price/cost/active flag, Type 1 on name/SKU

SCD2 rows carry ``effective_from`` / ``effective_to`` (half-open interval,
``9999-12-31`` for the current row), ``is_current`` and ``version_number``.
The first version of every key starts at ``1900-01-01`` so facts that arrive
before the dimension row was first *seen* still resolve to a version. Facts
join to the version that was effective at the event time (point-in-time).

Crash safety: step order is (1) Type-1 update, (2) expire changed rows,
(3) append new versions. A crash after (2) leaves keys with history but no
current row; the next run detects exactly that and appends the missing
version, so the operation is re-runnable without duplicating versions.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import pyarrow as pa

from . import delta_io
from . import reference_data as ref
from .config import LakehouseConfig
from .meta import MetaStore, utcnow

logger = logging.getLogger("lakehouse.dimensions")

FAR_PAST = "1900-01-01 00:00:00+00"
FAR_FUTURE = "9999-12-31 00:00:00+00"


# ---------------------------------------------------------------- dim_date
def build_dim_date(config: LakehouseConfig, meta: MetaStore, run_id: str,
                   start: str = "2020-01-01", end: str = "2030-12-31") -> dict[str, Any]:
    started = utcnow()
    path = config.table_path("gold", "dim_date")
    if delta_io.exists(path):  # static reference dimension: build once
        meta.log_run(run_id, "gold", "dim_date", "SKIPPED", started, delta_version=delta_io.version(path))
        return {"table": "dim_date", "created": False}
    con = delta_io.connect(config, "dim_date")
    try:
        sql = f"""
        SELECT CAST(strftime(d, '%Y%m%d') AS INTEGER) AS date_key,
               CAST(d AS DATE) AS full_date,
               CAST(year(d) AS INTEGER) AS year,
               CAST(quarter(d) AS INTEGER) AS quarter,
               CAST(month(d) AS INTEGER) AS month,
               monthname(d) AS month_name,
               CAST(day(d) AS INTEGER) AS day_of_month,
               CAST(isodow(d) AS INTEGER) AS day_of_week,
               dayname(d) AS day_name,
               CAST(weekofyear(d) AS INTEGER) AS iso_week,
               isodow(d) IN (6, 7) AS is_weekend,
               day(d) = 1 AS is_month_start,
               d = last_day(d) AS is_month_end,
               strftime(d, '%Y%m') AS year_month,
               CAST(CASE WHEN month(d) >= 4 THEN year(d) + 1 ELSE year(d) END AS INTEGER) AS fiscal_year,
               CAST(((month(d) + 8) % 12) // 3 + 1 AS INTEGER) AS fiscal_quarter
        FROM range(DATE '{start}', DATE '{end}' + INTERVAL 1 DAY, INTERVAL 1 DAY) t(d)
        """
        delta_io.write(path, con.sql(sql).to_arrow_reader(10_000), mode="overwrite")
    finally:
        con.close()
    rows = delta_io.row_count(path)
    meta.log_run(run_id, "gold", "dim_date", "SUCCESS", started, rows_out=rows, rows_inserted=rows,
                 delta_version=delta_io.version(path))
    return {"table": "dim_date", "created": True, "rows": rows}


# ------------------------------------------------------------ dim_location
def build_dim_location(config: LakehouseConfig, meta: MetaStore, run_id: str) -> dict[str, Any]:
    """SCD Type 1: new locations inserted, changed attributes overwritten."""
    started = utcnow()
    path = config.table_path("gold", "dim_location")
    region_case = " ".join(f"WHEN '{c}' THEN '{rg}'" for c, (_, rg) in ref.CITIES.items())
    con = delta_io.connect(config, "dim_location")
    try:
        for entity in ("customers", "orders"):
            if delta_io.exists(config.table_path("silver", entity)):
                delta_io.register(con, f"s_{entity}", config.table_path("silver", entity))
        parts = []
        if delta_io.exists(config.table_path("silver", "customers")):
            parts.append("SELECT city, state FROM s_customers")
        if delta_io.exists(config.table_path("silver", "orders")):
            parts.append("SELECT shipping_city AS city, shipping_state AS state FROM s_orders")
        if not parts:
            meta.log_run(run_id, "gold", "dim_location", "SKIPPED", started, error="no silver tables")
            return {"table": "dim_location", "created": False}
        existing = "SELECT location_code, location_key FROM dim_location_existing" if delta_io.exists(path) \
            else "SELECT NULL::VARCHAR AS location_code, NULL::BIGINT AS location_key WHERE false"
        if delta_io.exists(path):
            delta_io.register(con, "dim_location_existing", path)
        sql = f"""
        WITH locs AS (
            SELECT DISTINCT city, state FROM ({' UNION ALL '.join(parts)}) WHERE city IS NOT NULL AND state IS NOT NULL
        ), coded AS (
            SELECT lower(city) || '|' || lower(state) AS location_code, city, state,
                   COALESCE(CASE city {region_case} END, 'Unknown') AS region, 'India' AS country
            FROM locs
        ), ex AS ({existing}),
        mx AS (SELECT COALESCE(max(location_key), 0) AS m FROM ex)
        SELECT CAST(COALESCE(ex.location_key, mx.m + row_number() OVER (
                   PARTITION BY ex.location_key IS NULL ORDER BY coded.location_code)) AS BIGINT) AS location_key,
               coded.location_code, coded.city, coded.state, coded.region, coded.country,
               now() AS _gold_updated_at
        FROM coded LEFT JOIN ex USING (location_code), mx
        """
        source = con.sql(sql).to_arrow_table()
    finally:
        con.close()
    if not delta_io.exists(path):
        unknown = pa.table({
            "location_key": pa.array([-1], pa.int64()), "location_code": ["unknown"], "city": ["Unknown"],
            "state": ["Unknown"], "region": ["Unknown"], "country": ["Unknown"],
            "_gold_updated_at": pa.array([datetime.now(timezone.utc)], source.schema.field("_gold_updated_at").type)})
        source = pa.concat_tables([unknown.select(source.column_names), source])
    metrics = delta_io.upsert(
        path, source, keys=["location_code"], exclude_update_cols=["location_key"],
        update_predicate="(t.city IS DISTINCT FROM s.city) OR (t.state IS DISTINCT FROM s.state) "
                         "OR (t.region IS DISTINCT FROM s.region)")
    meta.log_run(run_id, "gold", "dim_location", "SUCCESS", started, rows_in=source.num_rows,
                 rows_out=delta_io.row_count(path), rows_inserted=metrics.get("num_target_rows_inserted", 0),
                 rows_updated=metrics.get("num_target_rows_updated", 0), delta_version=delta_io.version(path))
    return {"table": "dim_location", **metrics}


# --------------------------------------------------------------- SCD Type 2
@dataclass(frozen=True)
class Scd2Spec:
    table: str
    silver_entity: str
    natural_key: str
    surrogate_key: str
    type2: tuple[str, ...]
    type1: tuple[str, ...]
    unknown_member: dict[str, Any]


CUSTOMERS_SCD = Scd2Spec(
    table="dim_customers", silver_entity="customers", natural_key="customer_id", surrogate_key="customer_key",
    type2=("city", "state", "region", "customer_segment", "is_active"),
    type1=("full_name", "email", "phone", "signup_date"),
    unknown_member={"customer_id": "UNKNOWN", "full_name": "Unknown", "city": "Unknown", "state": "Unknown",
                    "region": "Unknown", "customer_segment": "UNKNOWN"},
)
PRODUCTS_SCD = Scd2Spec(
    table="dim_products", silver_entity="products", natural_key="product_id", surrogate_key="product_key",
    type2=("category", "unit_price", "unit_cost", "is_active"),
    type1=("product_name", "sku"),
    unknown_member={"product_id": "UNKNOWN", "product_name": "Unknown", "category": "Unknown", "sku": "UNKNOWN"},
)


def _hash_expr(columns: tuple[str, ...], prefix: str = "") -> str:
    parts = ", ".join(f"COALESCE(CAST({prefix}{c} AS VARCHAR), '∅')" for c in columns)
    return f"md5(concat_ws('|', {parts}))"


def apply_scd2(config: LakehouseConfig, meta: MetaStore, run_id: str, spec: Scd2Spec,
               as_of: datetime | None = None) -> dict[str, Any]:
    started = utcnow()
    as_of = as_of or started
    as_of_sql = as_of.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f+00")
    silver_path = config.table_path("silver", spec.silver_entity)
    path = config.table_path("gold", spec.table)
    if not delta_io.exists(silver_path):
        meta.log_run(run_id, "gold", spec.table, "SKIPPED", started, error="no silver table")
        return {"table": spec.table, "skipped": True}
    nk, sk = spec.natural_key, spec.surrogate_key
    attrs = (*spec.type2, *spec.type1)
    attr_list = ", ".join(attrs)
    hash_s = _hash_expr(spec.type2, "s.")
    con = delta_io.connect(config, spec.table)
    stats = {"table": spec.table, "new_keys": 0, "new_versions": 0, "expired": 0, "type1_updates": 0}
    try:
        delta_io.register(con, "silver", silver_path)
        if not delta_io.exists(path):
            return _initial_load(config, meta, run_id, spec, con, started, attr_list, hash_s)

        delta_io.register(con, "dim", path)
        con.execute(f"CREATE OR REPLACE TABLE cur AS SELECT * FROM dim WHERE is_current AND {sk} <> -1")
        con.execute(f"""
            CREATE OR REPLACE TABLE hist AS
            SELECT {nk}, max(version_number) AS max_version, max(effective_to) AS last_to
            FROM dim WHERE {sk} <> -1 GROUP BY {nk}""")

        # ---- (1) Type 1: overwrite attributes on every historical version ----
        t1_diff = " OR ".join(f"s.{c} IS DISTINCT FROM c.{c}" for c in spec.type1)
        type1_src = con.sql(
            f"SELECT s.{nk}, {', '.join('s.' + c for c in spec.type1)} FROM silver s "
            f"JOIN cur c ON c.{nk} = s.{nk} WHERE {t1_diff}").to_arrow_table()

        # ---- (2) Type 2: attribute versions that changed ----------------------
        expire_src = con.sql(
            f"SELECT s.{nk}, TIMESTAMPTZ '{as_of_sql}' AS expire_at FROM silver s "
            f"JOIN cur c ON c.{nk} = s.{nk} WHERE {hash_s} <> c.row_hash").to_arrow_table()

        # ---- (3) New versions: unseen keys, changed keys, or crash-recovery keys
        mx = con.execute(f"SELECT COALESCE(max({sk}), 0) FROM dim").fetchall()[0][0]
        new_rows = con.sql(f"""
            SELECT CAST({mx} + row_number() OVER (ORDER BY s.{nk}) AS BIGINT) AS {sk},
                   s.{nk}, {', '.join('s.' + c for c in attrs)},
                   CASE WHEN h.{nk} IS NULL THEN TIMESTAMPTZ '{FAR_PAST}'
                        WHEN c.{nk} IS NOT NULL THEN TIMESTAMPTZ '{as_of_sql}'
                        ELSE h.last_to END AS effective_from,
                   TIMESTAMPTZ '{FAR_FUTURE}' AS effective_to,
                   TRUE AS is_current,
                   CAST(COALESCE(h.max_version, 0) + 1 AS INTEGER) AS version_number,
                   {hash_s} AS row_hash,
                   now() AS _gold_updated_at
            FROM silver s
            LEFT JOIN cur c ON c.{nk} = s.{nk}
            LEFT JOIN hist h ON h.{nk} = s.{nk}
            WHERE c.{nk} IS NULL OR {hash_s} <> c.row_hash""").to_arrow_table()
        stats["new_keys"] = con.execute(
            f"SELECT count(*) FROM silver s LEFT JOIN hist h ON h.{nk} = s.{nk} WHERE h.{nk} IS NULL").fetchall()[0][0]
    finally:
        con.close()

    table = delta_io.DeltaTable(path)
    if type1_src.num_rows:
        table.merge(type1_src, f"t.{nk} = s.{nk}", source_alias="s", target_alias="t") \
            .when_matched_update({c: f"s.{c}" for c in spec.type1}).execute()
        stats["type1_updates"] = type1_src.num_rows
    if expire_src.num_rows:
        delta_io.DeltaTable(path).merge(
            expire_src, f"t.{nk} = s.{nk} AND t.is_current = true", source_alias="s", target_alias="t") \
            .when_matched_update({"is_current": "false", "effective_to": "s.expire_at"}).execute()
        stats["expired"] = expire_src.num_rows
    if new_rows.num_rows:
        delta_io.write(path, new_rows, mode="append")
        stats["new_versions"] = new_rows.num_rows
    meta.log_run(run_id, "gold", spec.table, "SUCCESS", started, rows_in=new_rows.num_rows,
                 rows_out=delta_io.row_count(path), rows_inserted=stats["new_versions"],
                 rows_updated=stats["expired"] + stats["type1_updates"], delta_version=delta_io.version(path))
    logger.info("SCD2 %s: %s", spec.table, stats)
    return stats


def _initial_load(config, meta, run_id, spec: Scd2Spec, con, started, attr_list: str, hash_s: str) -> dict[str, Any]:
    nk, sk = spec.natural_key, spec.surrogate_key
    path = config.table_path("gold", spec.table)
    unknown_cols = ", ".join(f"{v!r} AS {k}" for k, v in spec.unknown_member.items())
    sql = f"""
        SELECT CAST(row_number() OVER (ORDER BY s.{nk}) AS BIGINT) AS {sk}, s.{nk},
               {', '.join('s.' + c for c in (*spec.type2, *spec.type1))},
               TIMESTAMPTZ '{FAR_PAST}' AS effective_from, TIMESTAMPTZ '{FAR_FUTURE}' AS effective_to,
               TRUE AS is_current, 1 AS version_number, {hash_s} AS row_hash, now() AS _gold_updated_at
        FROM silver s
        UNION ALL BY NAME
        SELECT CAST(-1 AS BIGINT) AS {sk}, {unknown_cols},
               TIMESTAMPTZ '{FAR_PAST}' AS effective_from, TIMESTAMPTZ '{FAR_FUTURE}' AS effective_to,
               TRUE AS is_current, 1 AS version_number, '' AS row_hash, now() AS _gold_updated_at
    """
    delta_io.write(path, con.sql(sql).to_arrow_reader(config.batch_rows), mode="append")
    rows = delta_io.row_count(path)
    meta.log_run(run_id, "gold", spec.table, "SUCCESS", started, rows_in=rows - 1, rows_out=rows,
                 rows_inserted=rows, delta_version=delta_io.version(path))
    return {"table": spec.table, "initial_load": True, "new_keys": rows - 1, "new_versions": rows - 1,
            "expired": 0, "type1_updates": 0}
