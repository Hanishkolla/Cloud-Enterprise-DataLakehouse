"""Silver/Gold behaviour against a dataset with *known* injected defects.

Expected counts come from ``defects_manifest.json`` written by the injector,
so these assertions are exact, not approximate.
"""
from datetime import datetime, timezone
from decimal import Decimal

import pytest

from lakehouse import delta_io
from lakehouse.meta import MetaStore
from tests.conftest import read

# injected defect name -> Silver reject rule code (per table)
REJECT_RULES = {
    "customers": {"INVALID_SIGNUP_DATE": "INVALID_SIGNUP_DATE"},
    "products": {"ZERO_PRICE": "NON_POSITIVE_UNIT_PRICE", "NEGATIVE_COST": "NEGATIVE_UNIT_COST"},
    "orders": {"NEGATIVE_AMOUNT": "NEGATIVE_ORDER_AMOUNT", "ZERO_QUANTITY": "NON_POSITIVE_QUANTITY",
               "INVALID_TIMESTAMP": "INVALID_ORDER_TIMESTAMP", "FUTURE_TIMESTAMP": "FUTURE_ORDER_TIMESTAMP",
               "MISSING_CUSTOMER": "MISSING_CUSTOMER_ID"},
    "payments": {"NEGATIVE_AMOUNT": "NON_POSITIVE_PAYMENT_AMOUNT", "ZERO_AMOUNT": "NON_POSITIVE_PAYMENT_AMOUNT",
                 "INVALID_TIMESTAMP": "INVALID_PAYMENT_TIMESTAMP", "INVALID_STATUS": "INVALID_PAYMENT_STATUS"},
    "inventory": {"NEGATIVE_QUANTITY": "NEGATIVE_ON_HAND_QUANTITY"},
    "shipments": {"INVALID_DELIVERY_DATE": "INVALID_ACTUAL_DELIVERY_DATE"},
    "returns": {"NEGATIVE_REFUND": "NEGATIVE_REFUND_AMOUNT"},
    "reviews": {"RATING_OUT_OF_RANGE": "RATING_OUT_OF_RANGE"},
}
WARN_RULES = {
    "customers": {"INVALID_EMAIL": "INVALID_EMAIL", "INVALID_PHONE": "INVALID_PHONE"},
    "products": {"PRICE_BELOW_COST": "PRICE_BELOW_COST"},
    "inventory": {"RESERVED_EXCEEDS_ON_HAND": "RESERVED_EXCEEDS_ON_HAND"},
}


def hits(world):
    rows = read(world["config"], "_meta", "rule_hits")
    out = {}
    for r in rows:
        out[(r["entity"], r["rule_code"], r["severity"])] = out.get((r["entity"], r["rule_code"], r["severity"]), 0) + r["hit_count"]
    return out


@pytest.mark.parametrize("entity", list(REJECT_RULES))
def test_every_injected_reject_defect_is_quarantined_exactly(world, entity):
    info = world["manifest"][entity]
    quarantined = len(read(world["config"], "quarantine", entity))
    assert quarantined == info["expected"]["silver_quarantined"]
    h = hits(world)
    expected_by_rule: dict[str, int] = {}
    for defect, rule in REJECT_RULES[entity].items():
        expected_by_rule[rule] = expected_by_rule.get(rule, 0) + info["defects"][defect]
    for rule, count in expected_by_rule.items():
        assert h.get((entity, rule, "REJECT"), 0) == count, rule


@pytest.mark.parametrize("entity", list(WARN_RULES))
def test_warnings_are_flagged_but_records_accepted(world, entity):
    info = world["manifest"][entity]
    h = hits(world)
    # Conditions that can also occur naturally in the generator's data (price<cost,
    # reserved>on_hand) must be >= injected; impossible-by-construction ones are exact.
    natural = {"PRICE_BELOW_COST", "RESERVED_EXCEEDS_ON_HAND"}
    for defect, rule in WARN_RULES[entity].items():
        got, injected = h.get((entity, rule, "WARN"), 0), info["defects"][defect]
        assert (got >= injected) if rule in natural else (got == injected), rule


def test_silver_holds_no_rejected_keys(world):
    for entity in ("orders", "payments", "customers"):
        key = {"orders": "order_id", "payments": "payment_id", "customers": "customer_id"}[entity]
        silver = {r[key] for r in read(world["config"], "silver", entity)}
        for q in read(world["config"], "quarantine", entity):
            assert q["_record_key"] not in silver


def test_quarantine_keeps_original_payload_and_reason(world):
    sample = world["manifest"]["orders"]["samples"]["NEGATIVE_AMOUNT"][0]
    row = read(world["config"], "quarantine", "orders", f"WHERE _record_key = '{sample['key']}'")[0]
    assert "NEGATIVE_ORDER_AMOUNT" in row["reject_codes"]
    assert sample["injected"]["order_amount"] in row["_payload"]


def test_corrections_restore_original_values(world):
    cfg, m = world["config"], world["manifest"]
    # money with currency symbol + separators
    s = m["orders"]["samples"]["CURRENCY_SYMBOL_AMOUNT"][0]
    row = read(cfg, "silver", "orders", f"WHERE order_id='{s['key']}'")[0]
    assert row["order_amount"] == Decimal(s["original"]["order_amount"]).quantize(Decimal("0.01"))
    # day-first timestamp
    s = m["orders"]["samples"]["MIXED_DATE_FORMAT"][0]
    row = read(cfg, "silver", "orders", f"WHERE order_id='{s['key']}'")[0]
    assert row["order_timestamp"] == datetime.fromisoformat(s["original"]["order_timestamp"])
    # status case/whitespace
    s = m["orders"]["samples"]["STATUS_MESSY_CASE"][0]
    assert read(cfg, "silver", "orders", f"WHERE order_id='{s['key']}'")[0]["order_status"] == s["original"]["order_status"]
    # phone without country code, city casing, state fixed from city
    s = m["customers"]["samples"]["PHONE_NO_PREFIX"][0]
    assert read(cfg, "silver", "customers", f"WHERE customer_id='{s['key']}'")[0]["phone"] == "+91" + s["injected"]["phone"]
    s = m["customers"]["samples"]["CITY_MESSY_CASE"][0]
    assert read(cfg, "silver", "customers", f"WHERE customer_id='{s['key']}'")[0]["city"] == s["original"]["city"]
    s = m["customers"]["samples"]["STATE_MISMATCH"][0]
    row = read(cfg, "silver", "customers", f"WHERE customer_id='{s['key']}'")[0]
    assert row["state"] == s["original"]["state"] and "STATE_CORRECTED" in row["_dq_warnings"]
    # categories, carriers, payment methods
    s = m["products"]["samples"]["CATEGORY_LOWERCASE"][0]
    assert read(cfg, "silver", "products", f"WHERE product_id='{s['key']}'")[0]["category"] == s["original"]["category"]
    s = m["shipments"]["samples"]["CARRIER_LOWERCASE"][0]
    assert read(cfg, "silver", "shipments", f"WHERE shipment_id='{s['key']}'")[0]["carrier"] == s["original"]["carrier"]
    s = m["payments"]["samples"]["METHOD_LOWERCASE"][0]
    assert read(cfg, "silver", "payments", f"WHERE payment_id='{s['key']}'")[0]["payment_method"] == s["original"]["payment_method"]


def test_corrections_do_not_create_false_amount_warnings(world):
    # Repaired "Rs. 1,234.50" amounts must still reconcile with qty*price*(1-discount).
    assert hits(world).get(("orders", "AMOUNT_MISMATCH", "WARN"), 0) == 0


def test_exact_duplicates_dropped_at_ingestion_conflicts_resolved_in_silver(world):
    for entity in ("orders", "payments", "customers"):
        exp = world["manifest"][entity]["expected"]
        assert world["ingest"][entity]["unchanged"] == exp["exact_duplicate_rows"]
    exp = world["manifest"]["orders"]["expected"]
    silver_run = next(r for r in world["result"]["silver"] if r["entity"] == "orders")
    assert silver_run["duplicates_removed"] == exp["conflicting_duplicate_rows"]
    # latest version wins
    s = world["manifest"]["orders"]["samples"]["DUP_CONFLICT"][0]
    row = read(world["config"], "silver", "orders", f"WHERE order_id='{s['key']}'")
    assert len(row) == 1 and row[0]["order_status"] == s["injected"]["order_status"]


def test_silver_row_counts_follow_accounting_identity(world):
    for entity, info in world["manifest"].items():
        silver_rows = delta_io.row_count(world["config"].table_path("silver", entity))
        exp = info["expected"]
        assert silver_rows == exp["distinct_keys"] - exp["silver_quarantined"], entity


def test_orphans_split_by_cause(world):
    cfg, m = world["config"], world["manifest"]
    orphans = read(cfg, "gold", "orphans")
    for fact, entity in (("fact_payments", "payments"), ("fact_deliveries", "shipments"), ("fact_returns", "returns")):
        not_found = [o for o in orphans if o["fact_name"] == fact and o["reason"] == "PARENT_NOT_FOUND"]
        assert len(not_found) == m[entity]["expected"]["orphans"], fact
        quarantined = [o for o in orphans if o["fact_name"] == fact and o["reason"] == "PARENT_QUARANTINED"]
        assert quarantined, "children of quarantined orders must be visible, not silently dropped"


def test_orders_with_unresolvable_customer_use_unknown_member(world):
    cfg = world["config"]
    con = delta_io.connect(cfg, "t_unknown")
    try:
        delta_io.register(con, "o", cfg.table_path("silver", "orders"))
        delta_io.register(con, "c", cfg.table_path("silver", "customers"))
        expected = con.execute("SELECT count(*) FROM o ANTI JOIN c USING (customer_id)").fetchall()[0][0]
    finally:
        con.close()
    unknown = len(read(cfg, "gold", "fact_orders", "WHERE is_unknown_customer"))
    assert unknown == expected >= world["manifest"]["orders"]["defects"]["ORPHAN_CUSTOMER"]
    assert all(r["customer_key"] == -1 for r in read(cfg, "gold", "fact_orders", "WHERE is_unknown_customer"))


def test_all_reconciliation_checks_pass(world):
    failed = [c for c in world["result"]["checks"] if not c["passed"]]
    assert not failed, failed
    assert len(world["result"]["checks"]) >= 40


def test_run_log_and_snapshots_recorded(world):
    runs = MetaStore(world["config"]).runs()
    assert {r["layer"] for r in runs} == {"bronze", "silver", "gold"}
    assert all(r["status"] == "SUCCESS" for r in runs)
    snap = world["result"]["snapshot"]
    assert {"bronze", "silver", "quarantine", "gold"} <= {s["layer"] for s in snap}
