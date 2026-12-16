"""Gold layer: star-schema facts built from Silver + conformed dimensions.

Facts are incremental: only Silver rows updated since the fact's watermark are
rebuilt, then MERGEd on the natural id (idempotent). Child facts (payments,
deliveries, returns) must resolve to an order; unresolvable children are
written to ``gold/orphans`` instead of being silently dropped or given a fake
parent, and are retried on every run (a late-arriving order resolves them).

Dimension keys are resolved *point-in-time*: the SCD2 version effective at the
event timestamp. A fact keeps the key it was loaded with; late-arriving
dimension changes do not restate history (use ``full_refresh`` to rebuild).
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any, Callable

import pyarrow as pa

from . import delta_io
from .config import LakehouseConfig
from .meta import MetaStore, TS, utcnow

logger = logging.getLogger("lakehouse.gold")

ORPHAN_SCHEMA = pa.schema([
    ("fact_name", pa.string()), ("record_key", pa.string()), ("parent_key", pa.string()),
    ("reason", pa.string()), ("detected_at", TS), ("silver_updated_at", TS),
])


def _date_key(col: str) -> str:
    return f"CAST(strftime({col}, '%Y%m%d') AS INTEGER)"


FACT_ORDERS_SQL = f"""
SELECT o.order_id,
       COALESCE(c.customer_key, -1) AS customer_key,
       COALESCE(p.product_key, -1) AS product_key,
       {_date_key('o.order_timestamp')} AS date_key,
       COALESCE(l.location_key, -1) AS ship_location_key,
       o.order_timestamp, o.quantity, o.unit_price, o.discount_pct,
       CAST(o.quantity * o.unit_price AS DECIMAL(18,2)) AS gross_amount,
       CAST(o.quantity * o.unit_price - o.order_amount AS DECIMAL(18,2)) AS discount_amount,
       o.order_amount AS net_amount, o.currency, o.order_status,
       CAST(o.quantity * p.unit_cost AS DECIMAL(18,2)) AS est_cogs,
       CAST(o.order_amount - o.quantity * p.unit_cost AS DECIMAL(18,2)) AS est_gross_profit,
       o.order_status = 'CANCELLED' AS is_cancelled,
       c.customer_key IS NULL AS is_unknown_customer,
       p.product_key IS NULL AS is_unknown_product,
       cardinality(o._dq_warnings) > 0 AS has_dq_warnings,
       strftime(o.order_timestamp, '%Y%m') AS order_year_month,
       o._silver_updated_at, now() AS _gold_loaded_at
FROM src o
LEFT JOIN dim_customers c ON c.customer_id = o.customer_id AND c.customer_key <> -1
     AND o.order_timestamp >= c.effective_from AND o.order_timestamp < c.effective_to
LEFT JOIN dim_products p ON p.product_id = o.product_id AND p.product_key <> -1
     AND o.order_timestamp >= p.effective_from AND o.order_timestamp < p.effective_to
LEFT JOIN dim_location l ON l.location_code = lower(o.shipping_city) || '|' || lower(o.shipping_state)
"""

FACT_PAYMENTS_SQL = f"""
SELECT s.payment_id, s.order_id, o.customer_key, o.product_key,
       {_date_key('s.payment_timestamp')} AS date_key, s.payment_timestamp,
       s.payment_method, s.payment_status, s.payment_amount, s.currency,
       o.net_amount AS order_net_amount,
       CAST(s.payment_amount - o.net_amount AS DECIMAL(18,2)) AS amount_variance,
       s.payment_status = 'FAILED' AS is_failed, s.payment_status = 'CAPTURED' AS is_captured,
       strftime(s.payment_timestamp, '%Y%m') AS payment_year_month,
       s._silver_updated_at, now() AS _gold_loaded_at
FROM src s JOIN fact_orders o ON o.order_id = s.order_id
"""

FACT_DELIVERIES_SQL = f"""
SELECT s.shipment_id, s.order_id, o.customer_key, o.ship_location_key,
       {_date_key('s.shipped_at')} AS date_key, s.carrier, s.shipped_at,
       s.promised_delivery_date, s.actual_delivery_date, s.shipment_status,
       CASE WHEN s.actual_delivery_date IS NOT NULL AND s.promised_delivery_date IS NOT NULL
            THEN CAST(date_diff('day', s.promised_delivery_date, s.actual_delivery_date) AS INTEGER) END
            AS delivery_delay_days,
       COALESCE(s.actual_delivery_date > s.promised_delivery_date, FALSE) AS is_late,
       s.shipment_status = 'DELIVERED' AS is_delivered_status,
       (s.shipment_status = 'DELIVERED') = (s.actual_delivery_date IS NOT NULL) AS is_status_consistent,
       CAST(date_diff('day', CAST(o.order_timestamp AS DATE), CAST(s.shipped_at AS DATE)) AS INTEGER)
            AS days_order_to_ship,
       date_diff('day', CAST(o.order_timestamp AS DATE), CAST(s.shipped_at AS DATE)) >= 0 AS is_timeline_consistent,
       strftime(s.shipped_at, '%Y%m') AS shipped_year_month,
       s._silver_updated_at, now() AS _gold_loaded_at
FROM src s JOIN fact_orders o ON o.order_id = s.order_id
"""

FACT_RETURNS_SQL = f"""
SELECT s.return_id, s.order_id, o.customer_key, o.product_key,
       {_date_key('s.return_timestamp')} AS date_key, s.return_timestamp,
       s.return_reason, s.return_status, s.refund_amount,
       o.net_amount AS order_net_amount,
       CASE WHEN o.net_amount > 0 THEN CAST(s.refund_amount / o.net_amount AS DECIMAL(18,4)) END AS refund_ratio,
       CAST(date_diff('day', CAST(o.order_timestamp AS DATE), CAST(s.return_timestamp AS DATE)) AS INTEGER)
            AS days_order_to_return,
       date_diff('day', CAST(o.order_timestamp AS DATE), CAST(s.return_timestamp AS DATE)) >= 0
            AS is_timeline_consistent,
       CAST(year(s.return_timestamp) AS VARCHAR) AS return_year,
       s._silver_updated_at, now() AS _gold_loaded_at
FROM src s JOIN fact_orders o ON o.order_id = s.order_id
"""

# name -> (silver entity, natural key, partition column, sql, parent-dependent?)
FACTS: dict[str, tuple[str, str, str, str, bool]] = {
    "fact_orders": ("orders", "order_id", "order_year_month", FACT_ORDERS_SQL, False),
    "fact_payments": ("payments", "payment_id", "payment_year_month", FACT_PAYMENTS_SQL, True),
    "fact_deliveries": ("shipments", "shipment_id", "shipped_year_month", FACT_DELIVERIES_SQL, True),
    "fact_returns": ("returns", "return_id", "return_year", FACT_RETURNS_SQL, True),
}
FACT_ORDER = list(FACTS)


def _empty(view_sql_keys: str) -> str:
    return f"SELECT NULL::VARCHAR AS {view_sql_keys} WHERE false"


def build_fact(config: LakehouseConfig, meta: MetaStore, run_id: str, fact: str,
               full_refresh: bool = False) -> dict[str, Any]:
    entity, key, partition, sql, needs_parent = FACTS[fact]
    started = utcnow()
    silver_path = config.table_path("silver", entity)
    path = config.table_path("gold", fact)
    stats: dict[str, Any] = {"table": fact, "rows": 0, "inserted": 0, "updated": 0, "orphans": 0}
    parent_missing = False
    if not delta_io.exists(silver_path):
        meta.log_run(run_id, "gold", fact, "SKIPPED", started, error="no silver table")
        return stats
    con = delta_io.connect(config, fact)
    try:
        delta_io.register(con, "silver_all", silver_path)
        for dim in ("dim_customers", "dim_products", "dim_location"):
            if delta_io.exists(config.table_path("gold", dim)):
                delta_io.register(con, dim, config.table_path("gold", dim))
        if fact == "fact_orders":
            missing_dims = [d for d in ("dim_customers", "dim_products", "dim_location")
                            if not delta_io.exists(config.table_path("gold", d))]
            if missing_dims:
                raise RuntimeError(f"Build dimensions first; missing {missing_dims}")
        else:
            orders_path = config.table_path("gold", "fact_orders")
            if delta_io.exists(orders_path):
                delta_io.register(con, "fact_orders", orders_path)
            else:
                # No order survived Silver: every child is an orphan by definition.
                parent_missing = True
                con.execute("CREATE OR REPLACE VIEW fact_orders AS SELECT NULL::VARCHAR AS order_id WHERE false")

        watermark = None if full_refresh else meta.get_watermark(f"gold:{fact}")
        wm_filter = f"_silver_updated_at > TIMESTAMPTZ '{watermark}'" if watermark else "TRUE"
        selection = f"({wm_filter})"
        if needs_parent and delta_io.exists(path) and not full_refresh:
            # Also retry children that previously had no fact row (e.g. were orphans).
            delta_io.register(con, "fact_existing", path)
            selection = f"({wm_filter} OR {key} NOT IN (SELECT {key} FROM fact_existing))"
        con.execute(f"CREATE OR REPLACE VIEW src AS SELECT * FROM silver_all WHERE {selection}")

        max_updated = con.execute(
            f"SELECT max(_silver_updated_at) FROM silver_all").fetchall()[0][0]
        candidates = con.execute("SELECT count(*) FROM src").fetchall()[0][0]

        # Orphans: every silver child whose parent order is not in fact_orders (full scan, cheap hash anti-join).
        if needs_parent:
            quarantine_orders = config.table_path("quarantine", "orders")
            if delta_io.exists(quarantine_orders):
                delta_io.register(con, "q_orders", quarantine_orders)
            else:
                con.execute("CREATE OR REPLACE VIEW q_orders AS SELECT NULL::VARCHAR AS _record_key WHERE false")
            orphan_rows = con.execute(f"""
                SELECT s.{key}, s.order_id, s._silver_updated_at,
                       CASE WHEN s.order_id IN (SELECT _record_key FROM q_orders)
                            THEN 'PARENT_QUARANTINED' ELSE 'PARENT_NOT_FOUND' END
                FROM silver_all s ANTI JOIN fact_orders o ON o.order_id = s.order_id""").fetchall()
            records = [{"fact_name": fact, "record_key": r[0], "parent_key": r[1],
                        "reason": r[3], "detected_at": utcnow(), "silver_updated_at": r[2]}
                       for r in orphan_rows]
            orphan_path = config.table_path("gold", "orphans")
            orphan_table = pa.Table.from_pylist(records, schema=ORPHAN_SCHEMA)
            if delta_io.exists(orphan_path):
                delta_io.write(orphan_path, orphan_table, mode="overwrite", predicate=f"fact_name = '{fact}'")
            elif records:
                delta_io.write(orphan_path, orphan_table, mode="append", partition_by=["fact_name"])
            stats["orphans"] = len(records)

        if candidates and not parent_missing:
            reader = con.sql(sql).to_arrow_reader(config.batch_rows)
            metrics = delta_io.upsert(path, reader, keys=[key], partition_by=[partition], merge_schema=True)
            stats["inserted"] = metrics.get("num_target_rows_inserted", 0)
            stats["updated"] = metrics.get("num_target_rows_updated", 0)
        stats["rows"] = candidates
        if max_updated is not None:
            meta.set_watermark(f"gold:{fact}", max_updated.isoformat())
    except Exception as exc:
        meta.log_run(run_id, "gold", fact, "FAILED", started, error=str(exc)[:500])
        raise
    finally:
        con.close()
    meta.log_run(run_id, "gold", fact, "SUCCESS", started, rows_in=stats["rows"], rows_out=delta_io.row_count(path),
                 rows_inserted=stats["inserted"], rows_updated=stats["updated"],
                 rows_rejected=stats["orphans"], delta_version=delta_io.version(path))
    logger.info("Gold %s: %s", fact, stats)
    return stats


def build_facts(config: LakehouseConfig, meta: MetaStore, run_id: str, full_refresh: bool = False) -> list[dict[str, Any]]:
    return [build_fact(config, meta, run_id, name, full_refresh) for name in FACT_ORDER]
