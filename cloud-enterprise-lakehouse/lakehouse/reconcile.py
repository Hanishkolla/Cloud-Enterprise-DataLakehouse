"""Cross-layer reconciliation: proves nothing was lost, duplicated or orphaned.

Every check returns ``{name, passed, detail}``. These are structural invariants
of the lakehouse (not test fixtures) and are exposed through the CLI so they can
be run against any data volume. Milestone 7 builds the full data-quality engine
on top of the same metadata.
"""
from __future__ import annotations

from typing import Any

from . import delta_io
from .config import LakehouseConfig
from .gold import FACTS
from .silver_specs import ENTITY_ORDER

Check = dict[str, Any]


def _check(name: str, passed: bool, detail: str) -> Check:
    return {"name": name, "passed": bool(passed), "detail": detail}


def _scalar(con, sql: str):
    return con.execute(sql).fetchall()[0][0]


def run_checks(config: LakehouseConfig) -> list[Check]:
    checks: list[Check] = []
    con = delta_io.connect(config, "reconcile")
    try:
        def reg(layer: str, name: str) -> bool:
            path = config.table_path(layer, name)
            if delta_io.exists(path):
                delta_io.register(con, f"{layer}_{name}", path)
                return True
            return False

        # --- Bronze -> Silver accounting ---------------------------------
        if delta_io.exists(config.table_path("_meta", "layer_runs")):
            delta_io.register(con, "runs", config.table_path("_meta", "layer_runs"))
        for entity in ENTITY_ORDER:
            if not (reg("bronze", entity) and reg("silver", entity)):
                continue
            bronze_rows = _scalar(con, f"SELECT count(*) FROM bronze_{entity}")
            accounted = con.execute(
                f"SELECT COALESCE(sum(rows_in),0), COALESCE(sum(rows_rejected + rows_duplicates_removed + rows_out),0) "
                f"FROM runs WHERE layer='silver' AND entity='{entity}' AND status='SUCCESS'").fetchall()[0]
            checks.append(_check(f"bronze_rows_fully_processed:{entity}", bronze_rows == accounted[0],
                                 f"bronze={bronze_rows}, silver_rows_in={accounted[0]}"))
            checks.append(_check(f"silver_row_accounting:{entity}", accounted[0] == accounted[1],
                                 f"rows_in={accounted[0]} = rejected+superseded+applied={accounted[1]}"))
            key = {"customers": "customer_id", "products": "product_id", "orders": "order_id",
                   "payments": "payment_id", "inventory": "inventory_id", "shipments": "shipment_id",
                   "returns": "return_id", "reviews": "review_id"}[entity]
            dups = _scalar(con, f"SELECT count(*) - count(DISTINCT {key}) FROM silver_{entity}")
            checks.append(_check(f"silver_key_unique:{entity}", dups == 0, f"duplicate keys={dups}"))

        # --- SCD2 integrity ----------------------------------------------
        for dim, nk, sk in (("dim_customers", "customer_id", "customer_key"),
                            ("dim_products", "product_id", "product_key")):
            if not reg("gold", dim):
                continue
            view = f"gold_{dim}"
            cur = _scalar(con, f"SELECT count(*) FROM (SELECT {nk} FROM {view} WHERE is_current GROUP BY {nk} HAVING count(*) <> 1)")
            checks.append(_check(f"{dim}:one_current_row_per_key", cur == 0, f"keys violating={cur}"))
            none_current = _scalar(con, f"SELECT count(*) FROM (SELECT {nk} FROM {view} GROUP BY {nk} HAVING sum(CASE WHEN is_current THEN 1 ELSE 0 END) = 0)")
            checks.append(_check(f"{dim}:every_key_has_current_row", none_current == 0, f"keys without current={none_current}"))
            gaps = _scalar(con, f"""SELECT count(*) FROM (
                SELECT effective_to, lead(effective_from) OVER (PARTITION BY {nk} ORDER BY version_number) AS nxt
                FROM {view}) WHERE nxt IS NOT NULL AND effective_to <> nxt""")
            checks.append(_check(f"{dim}:no_gaps_or_overlaps", gaps == 0, f"broken intervals={gaps}"))
            dup_sk = _scalar(con, f"SELECT count(*) - count(DISTINCT {sk}) FROM {view}")
            checks.append(_check(f"{dim}:surrogate_key_unique", dup_sk == 0, f"duplicates={dup_sk}"))

        # --- Facts ---------------------------------------------------------
        have_dims = all(reg("gold", d) for d in ("dim_customers", "dim_products", "dim_location", "dim_date"))
        reg("gold", "orphans")
        for fact, (entity, key, _part, _sql, needs_parent) in FACTS.items():
            if not (reg("gold", fact) and reg("silver", entity)):
                continue
            fact_rows = _scalar(con, f"SELECT count(*) FROM gold_{fact}")
            silver_rows = _scalar(con, f"SELECT count(*) FROM silver_{entity}")
            orphans = 0
            if needs_parent and delta_io.exists(config.table_path("gold", "orphans")):
                orphans = _scalar(con, f"SELECT count(*) FROM gold_orphans WHERE fact_name='{fact}'")
            checks.append(_check(f"{fact}:silver_equals_fact_plus_orphans", silver_rows == fact_rows + orphans,
                                 f"silver={silver_rows}, fact={fact_rows}, orphans={orphans}"))
            dup = _scalar(con, f"SELECT count(*) - count(DISTINCT {key}) FROM gold_{fact}")
            checks.append(_check(f"{fact}:grain_unique", dup == 0, f"duplicate {key}={dup}"))
            if have_dims:
                for col, dim, dk in (("customer_key", "dim_customers", "customer_key"),
                                     ("product_key", "dim_products", "product_key"),
                                     ("ship_location_key", "dim_location", "location_key"),
                                     ("date_key", "dim_date", "date_key")):
                    if col in {r[0] for r in con.execute(f"DESCRIBE gold_{fact}").fetchall()}:
                        bad = _scalar(con, f"SELECT count(*) FROM gold_{fact} f ANTI JOIN gold_{dim} d ON d.{dk} = f.{col}")
                        checks.append(_check(f"{fact}:fk_integrity:{col}", bad == 0, f"dangling={bad}"))

        # --- Monetary reconciliation ---------------------------------------
        if reg("gold", "fact_orders") and reg("silver", "orders"):
            s = _scalar(con, "SELECT COALESCE(sum(order_amount),0) FROM silver_orders")
            g = _scalar(con, "SELECT COALESCE(sum(net_amount),0) FROM gold_fact_orders")
            checks.append(_check("revenue_silver_equals_gold", s == g, f"silver={s}, gold={g}"))
        if reg("gold", "fact_payments") and reg("silver", "payments"):
            s = _scalar(con, "SELECT COALESCE(sum(payment_amount),0) FROM silver_payments")
            g = _scalar(con, "SELECT COALESCE(sum(payment_amount),0) FROM gold_fact_payments")
            o = 0
            if delta_io.exists(config.table_path("gold", "orphans")):
                o = _scalar(con, """SELECT COALESCE(sum(p.payment_amount),0) FROM silver_payments p
                                    JOIN gold_orphans x ON x.record_key = p.payment_id AND x.fact_name='fact_payments'""")
            checks.append(_check("payments_silver_equals_gold_plus_orphans", s == g + o,
                                 f"silver={s}, gold={g}, orphan={o}"))
    finally:
        con.close()
    return checks
