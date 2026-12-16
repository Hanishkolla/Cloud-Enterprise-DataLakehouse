"""Hand-built scenarios with exact expected outcomes (SCD2, incrementality, recovery...)."""
import csv
import dataclasses
from datetime import datetime, timezone
from pathlib import Path

import pytest
from deltalake import DeltaTable

from lakehouse import bronze, delta_io, dimensions, pipeline, silver
from lakehouse.config import LakehouseConfig
from lakehouse.meta import MetaStore
from lakehouse.reconcile import run_checks
from lakehouse.silver_specs import CUSTOMERS, Col, SPECS, r
from lakehouse.sources import SOURCES, ingest_directory
from tests.conftest import read

HEADERS = {
    "customers": ["customer_id", "full_name", "email", "phone", "city", "state", "signup_date", "customer_segment", "is_active"],
    "products": ["product_id", "product_name", "category", "unit_cost", "unit_price", "sku", "is_active"],
    "orders": ["order_id", "customer_id", "product_id", "order_timestamp", "quantity", "unit_price", "discount_pct",
               "order_amount", "currency", "order_status", "shipping_city", "shipping_state"],
    "payments": ["payment_id", "order_id", "payment_timestamp", "payment_method", "payment_amount", "currency",
                 "payment_status", "transaction_reference"],
    "inventory": ["inventory_id", "product_id", "warehouse_code", "on_hand_quantity", "reserved_quantity",
                  "reorder_level", "snapshot_date"],
    "shipments": ["shipment_id", "order_id", "carrier", "shipped_at", "promised_delivery_date",
                  "actual_delivery_date", "shipment_status"],
    "returns": ["return_id", "order_id", "return_timestamp", "return_reason", "refund_amount", "return_status"],
    "reviews": ["review_id", "order_id", "customer_id", "product_id", "rating", "review_text", "review_timestamp"],
}


def base_data():
    return {
        "customers": [
            ["C1", "Asha", "asha@example.test", "+919876543210", "Hyderabad", "Telangana", "2024-01-01", "NEW", "true"],
            ["C2", "Ravi", "ravi@example.test", "+919876543211", "Bengaluru", "Karnataka", "2024-02-01", "REGULAR", "true"]],
        "products": [["P1", "Widget", "Electronics", "100.00", "150.00", "SKU-1", "true"],
                     ["P2", "Gadget", "Home", "50.00", "80.00", "SKU-2", "true"]],
        "orders": [["O1", "C1", "P1", "2025-03-01T10:00:00+00:00", "2", "150.00", "0.0", "300.00", "INR", "PLACED",
                    "Hyderabad", "Telangana"]],
        "payments": [["PAY1", "O1", "2025-03-01T10:05:00+00:00", "UPI", "300.00", "INR", "CAPTURED", "tx1"]],
        "inventory": [["INV1", "P1", "WH-01", "100", "5", "20", "2026-12-01"]],
        "shipments": [["SHP1", "O1", "BlueDart", "2025-03-02T00:00:00+00:00", "2025-03-05", "2025-03-05", "DELIVERED"]],
        "returns": [["RET1", "O1", "2025-03-10T00:00:00+00:00", "DAMAGED", "100.00", "REFUNDED"]],
        "reviews": [["REV1", "O1", "C1", "P1", "5", "great", "2025-03-12T00:00:00+00:00"]],
    }


class World:
    def __init__(self, root: Path, data=None, headers=None):
        self.root, self.data = root, data or base_data()
        self.headers = headers or {k: list(v) for k, v in HEADERS.items()}
        self.config = LakehouseConfig(ingestion_dir=root / "ingest", lake_dir=root / "lake")
        self.meta = MetaStore(self.config)

    def write(self):
        (self.root / "csv").mkdir(exist_ok=True)
        for name, rows in self.data.items():
            with (self.root / "csv" / f"{name}.csv").open("w", newline="", encoding="utf-8") as f:
                w = csv.writer(f); w.writerow(self.headers[name]); w.writerows(rows)

    def run(self, as_of=None, **kw):
        self.write()
        ingest_directory(self.root / "csv", self.root / "ingest", self.root / "state.sqlite3")
        return pipeline.run_all(self.config, as_of=as_of, **kw)

    def table(self, layer, name, where=""):
        return read(self.config, layer, name, where)


@pytest.fixture
def w(tmp_path):
    return World(tmp_path)


def test_first_run_builds_all_layers_and_passes_checks(w):
    out = w.run()
    assert all(c["passed"] for c in out["checks"]), [c for c in out["checks"] if not c["passed"]]
    assert len(w.table("gold", "fact_orders")) == 1
    f = w.table("gold", "fact_orders")[0]
    assert f["net_amount"] == 300 and f["gross_amount"] == 300 and f["est_cogs"] == 200 and f["est_gross_profit"] == 100
    assert f["date_key"] == 20250301 and f["order_year_month"] == "202503"
    assert w.table("gold", "fact_payments")[0]["amount_variance"] == 0
    d = w.table("gold", "fact_deliveries")[0]
    assert d["delivery_delay_days"] == 0 and d["is_late"] is False and d["is_status_consistent"] is True


def test_rerun_without_new_data_is_a_noop(w):
    w.run()
    paths = {n: w.config.table_path(l, n) for l, n in
             [("silver", "orders"), ("silver", "customers"), ("gold", "fact_orders"),
              ("gold", "dim_customers"), ("gold", "dim_products")]}
    before = {n: delta_io.version(p) for n, p in paths.items()}
    counts = {n: delta_io.row_count(p) for n, p in paths.items()}
    out = w.run()
    assert {n: delta_io.version(p) for n, p in paths.items()} == before
    assert {n: delta_io.row_count(p) for n, p in paths.items()} == counts
    assert all(b["files_loaded"] == 0 for b in out["bronze"].values())


def test_silver_is_incremental_only_new_rows_processed(w):
    w.run()
    w.data["customers"].append(["C3", "Meena", "meena@example.test", "+919876543212", "Chennai", "Tamil Nadu",
                                "2024-03-01", "NEW", "true"])
    out = w.run()
    assert next(s for s in out["silver"] if s["entity"] == "customers")["rows_in"] == 1
    assert len(w.table("silver", "customers")) == 3


def test_scd2_type2_history_type1_overwrite_and_point_in_time_facts(w):
    w.run()
    v1_key = w.table("gold", "dim_customers", "WHERE customer_id='C1'")[0]["customer_key"]
    o1_key = w.table("gold", "fact_orders", "WHERE order_id='O1'")[0]["customer_key"]
    assert o1_key == v1_key
    # C1 moves city + segment (Type 2) and changes email (Type 1); a new order after the change.
    c1 = w.data["customers"][0]
    c1[2], c1[4], c1[5], c1[7] = "asha.new@example.test", "Pune", "Maharashtra", "PREMIUM"
    w.data["orders"].append(["O2", "C1", "P1", "2026-07-01T10:00:00+00:00", "1", "150.00", "0.0", "150.00", "INR",
                             "PLACED", "Pune", "Maharashtra"])
    as_of = datetime(2026, 6, 1, tzinfo=timezone.utc)
    out = w.run(as_of=as_of)
    versions = w.table("gold", "dim_customers", "WHERE customer_id='C1' ORDER BY version_number")
    assert [v["version_number"] for v in versions] == [1, 2]
    old, new = versions
    assert old["is_current"] is False and old["effective_to"] == as_of and old["city"] == "Hyderabad"
    assert new["is_current"] is True and new["effective_from"] == as_of and new["city"] == "Pune"
    assert new["customer_segment"] == "PREMIUM" and old["customer_segment"] == "NEW"
    # Type 1: email overwritten on BOTH versions
    assert {v["email"] for v in versions} == {"asha.new@example.test"}
    # Untouched customer keeps a single version
    assert len(w.table("gold", "dim_customers", "WHERE customer_id='C2'")) == 1
    # Point-in-time: old order keeps the old key; new order gets the new key
    assert w.table("gold", "fact_orders", "WHERE order_id='O1'")[0]["customer_key"] == old["customer_key"]
    assert w.table("gold", "fact_orders", "WHERE order_id='O2'")[0]["customer_key"] == new["customer_key"]
    assert all(c["passed"] for c in out["checks"]), [c for c in out["checks"] if not c["passed"]]
    # Re-running with identical data must not create another version.
    w.run(as_of=as_of)
    assert len(w.table("gold", "dim_customers", "WHERE customer_id='C1'")) == 2


def test_scd2_unknown_member_exists_and_is_never_versioned(w):
    w.run()
    assert len(w.table("gold", "dim_customers", "WHERE customer_key = -1")) == 1
    assert len(w.table("gold", "dim_products", "WHERE product_key = -1")) == 1


def test_scd2_recovers_when_a_run_died_after_expiring(w):
    w.run()
    path = w.config.table_path("gold", "dim_customers")
    as_of = datetime(2026, 6, 1, tzinfo=timezone.utc)
    # Simulate the crash window: expire done (step 2), new version never appended (step 3).
    DeltaTable(path).update(predicate="customer_id = 'C2'",
                            new_values={"is_current": False, "effective_to": as_of})
    out = w.run(as_of=as_of)
    rows = w.table("gold", "dim_customers", "WHERE customer_id='C2' ORDER BY version_number")
    assert [x["version_number"] for x in rows] == [1, 2]
    assert [x["is_current"] for x in rows] == [False, True]
    assert rows[1]["effective_from"] == rows[0]["effective_to"]
    assert all(c["passed"] for c in out["checks"]), [c for c in out["checks"] if not c["passed"]]


def test_late_arriving_order_resolves_orphan_payment(w):
    w.data["payments"].append(["PAY2", "O2", "2025-04-01T10:05:00+00:00", "CARD", "150.00", "INR", "CAPTURED", "tx2"])
    w.run()
    orphans = w.table("gold", "orphans")
    assert [(o["record_key"], o["reason"]) for o in orphans] == [("PAY2", "PARENT_NOT_FOUND")]
    assert len(w.table("gold", "fact_payments")) == 1
    w.data["orders"].append(["O2", "C2", "P2", "2025-04-01T10:00:00+00:00", "1", "150.00", "0.0", "150.00", "INR",
                             "PLACED", "Bengaluru", "Karnataka"])
    out = w.run()
    assert w.table("gold", "orphans") == []
    assert {p["payment_id"] for p in w.table("gold", "fact_payments")} == {"PAY1", "PAY2"}
    assert all(c["passed"] for c in out["checks"])


def test_bronze_load_is_idempotent_per_file(w):
    w.run()
    rows = delta_io.row_count(w.config.table_path("bronze", "orders"))
    again = bronze.load_source(w.config, w.meta, "again", "orders")
    assert again["files_loaded"] == 0 and again["files_skipped"] == 1 and again["rows_loaded"] == 0
    assert delta_io.row_count(w.config.table_path("bronze", "orders")) == rows


def test_time_travel_reads_previous_silver_version(w):
    w.run()
    v0 = delta_io.version(w.config.table_path("silver", "customers"))
    w.data["customers"][1][4], w.data["customers"][1][5] = "Chennai", "Tamil Nadu"
    w.run()
    path = w.config.table_path("silver", "customers")
    assert delta_io.version(path) > v0
    con = delta_io.connect(w.config, "tt")
    try:
        delta_io.register(con, "old", path, version=v0)
        delta_io.register(con, "new", path)
        assert con.execute("SELECT city FROM old WHERE customer_id='C2'").fetchall() == [("Bengaluru",)]
        assert con.execute("SELECT city FROM new WHERE customer_id='C2'").fetchall() == [("Chennai",)]
    finally:
        con.close()
    ops = [h["operation"] for h in delta_io.history(path)]
    assert "MERGE" in ops


def test_invalid_update_keeps_last_known_good_and_quarantines_new_version(w):
    w.run()
    w.data["orders"][0][7] = "-300.00"          # same key, now invalid
    w.run()
    assert w.table("silver", "orders")[0]["order_amount"] == 300
    q = w.table("quarantine", "orders")
    assert len(q) == 1 and "NEGATIVE_ORDER_AMOUNT" in q[0]["reject_codes"]


def test_new_source_column_is_logged_and_preserved_not_lost(w):
    w.run()
    w.headers["customers"] = HEADERS["customers"] + ["loyalty_tier"]
    w.data["customers"] = [row + ["GOLD"] for row in w.data["customers"]]
    w.data["customers"].append(["C3", "Meena", "m@example.test", "9876543212", "Chennai", "Tamil Nadu",
                                "2024-03-01", "NEW", "true", "SILVER"])
    w.run()
    drift = w.table("_meta", "schema_drift")
    assert any(d["entity"] == "customers" and d["change"] == "NEW_COLUMN" and d["column_name"] == "loyalty_tier" for d in drift)
    c3 = w.table("silver", "customers", "WHERE customer_id='C3'")[0]
    assert c3["phone"] == "+919876543212" and "SILVER" in c3["_extra_fields"]


def test_missing_required_source_column_is_detected_and_rejected_not_silent(w):
    w.headers["orders"] = [h for h in HEADERS["orders"] if h != "order_status"]
    w.data["orders"] = [row[:9] + row[10:] for row in w.data["orders"]]
    w.run()
    drift = w.table("_meta", "schema_drift")
    assert any(d["entity"] == "orders" and d["change"] == "MISSING_COLUMN" and d["column_name"] == "order_status" for d in drift)
    assert w.table("silver", "orders") == [] if delta_io.exists(w.config.table_path("silver", "orders")) else True
    assert "MISSING_ORDER_STATUS" in w.table("quarantine", "orders")[0]["reject_codes"]


def test_silver_schema_evolution_adds_column_without_losing_rows(w):
    w.run()
    before = delta_io.row_count(w.config.table_path("silver", "customers"))
    evolved = dataclasses.replace(
        CUSTOMERS, raw_fields=CUSTOMERS.raw_fields + ("loyalty_tier",),
        columns=CUSTOMERS.columns + (Col("loyalty_tier", r("loyalty_tier")),))
    w.headers["customers"] = HEADERS["customers"] + ["loyalty_tier"]
    w.data["customers"] = [row + ["GOLD"] for row in w.data["customers"]]
    w.write()
    ingest_directory(w.root / "csv", w.root / "ingest", w.root / "state.sqlite3")
    bronze.load_source(w.config, w.meta, "evo", "customers")
    silver.process_entity(w.config, w.meta, "evo", evolved)
    assert "loyalty_tier" in delta_io.schema_names(w.config.table_path("silver", "customers"))
    rows = w.table("silver", "customers")
    assert len(rows) == before and {x["loyalty_tier"] for x in rows} == {"GOLD"}


def test_reconcile_detects_corruption(w):
    """The checks must be able to fail: delete a Gold fact row and expect a red check."""
    w.run()
    DeltaTable(w.config.table_path("gold", "fact_orders")).delete("order_id = 'O1'")
    failed = {c["name"] for c in run_checks(w.config) if not c["passed"]}
    assert "fact_orders:silver_equals_fact_plus_orphans" in failed
    assert "revenue_silver_equals_gold" in failed


def test_dim_date_is_complete_and_uses_indian_fiscal_year(w):
    w.run()
    d = {x["full_date"].isoformat(): x for x in w.table("gold", "dim_date", "WHERE year = 2025 AND month IN (3,4)")}
    assert d["2025-03-31"]["fiscal_year"] == 2025 and d["2025-04-01"]["fiscal_year"] == 2026
    assert d["2025-04-01"]["fiscal_quarter"] == 1 and d["2025-03-31"]["fiscal_quarter"] == 4
    assert delta_io.row_count(w.config.table_path("gold", "dim_date")) == 4018


def test_gold_facts_are_partitioned_and_prune(w):
    w.run()
    for fact, col in (("fact_orders", "order_year_month"), ("fact_payments", "payment_year_month")):
        assert DeltaTable(w.config.table_path("gold", fact)).metadata().partition_columns == [col]
