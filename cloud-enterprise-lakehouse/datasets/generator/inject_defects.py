"""Inject realistic, *known* data defects into a clean synthetic dataset.

The Milestone 2 generator emits perfectly clean data, which cannot exercise a
Silver layer. This module copies a clean dataset directory and corrupts a
seeded fraction of rows, writing ``defects_manifest.json`` with exact counts
and sample keys so tests (and reviewers) can verify the pipeline caught
precisely what was injected.

Each row receives at most one defect, so defect counts are additive and the
expected outcomes are exact:

* ``reject``       -> must land in quarantine (not in Silver)
* ``correct``      -> must be repaired and accepted; value equals the original
* ``warn``         -> accepted, flagged with a data-quality warning
* ``orphan``       -> valid in Silver, unresolvable parent key (Gold orphan)
* ``dup_exact``    -> extra identical row (idempotent ingestion drops it)
* ``dup_conflict`` -> extra row, same key, changed attribute (latest wins)

All data remains fictional and synthetic.
"""
from __future__ import annotations

import argparse
import csv
import json
import random
import shutil
from datetime import datetime
from pathlib import Path
from typing import Callable

Row = dict[str, str]
SAMPLE_LIMIT = 5


def _fmt_dmy_hm(ts: str) -> str:
    return datetime.fromisoformat(ts).strftime("%d/%m/%Y %H:%M")


def _fmt_dmy(date_or_ts: str) -> str:
    return datetime.fromisoformat(date_or_ts).strftime("%d/%m/%Y")


def _fmt_money(value: str) -> str:
    return f"Rs. {float(value):,.2f}"


# Each defect: (name, kind, mutator(row, rng) -> None). Mutators edit in place.
def _set(**fields: str) -> Callable[[Row, random.Random], None]:
    def apply(row: Row, _rng: random.Random) -> None:
        row.update(fields)
    return apply


def _mutate(field: str, fn: Callable[[str], str]) -> Callable[[Row, random.Random], None]:
    def apply(row: Row, _rng: random.Random) -> None:
        row[field] = fn(row[field])
    return apply


def _bad_email(row: Row, rng: random.Random) -> None:
    row["email"] = rng.choice(["not-an-email", "a@b", "x@@y.com", "missing-at.example.test"])


DEFECTS: dict[str, list[tuple[str, str, Callable[[Row, random.Random], None]]]] = {
    "customers": [
        ("INVALID_EMAIL", "warn", _bad_email),
        ("PHONE_NO_PREFIX", "correct", _mutate("phone", lambda p: p[-10:])),
        ("INVALID_PHONE", "warn", _set(phone="12345")),
        ("CITY_MESSY_CASE", "correct", _mutate("city", lambda c: f"  {c.upper()} ")),
        ("STATE_MISMATCH", "correct", _set(state="Goa")),
        ("MIXED_DATE_FORMAT", "correct", _mutate("signup_date", _fmt_dmy)),
        ("INVALID_SIGNUP_DATE", "reject", _set(signup_date="31/02/2024")),
        ("DUP_EXACT", "dup_exact", lambda r, g: None),
    ],
    "products": [
        ("ZERO_PRICE", "reject", _set(unit_price="0")),
        ("NEGATIVE_COST", "reject", _set(unit_cost="-10.00")),
        ("PRICE_BELOW_COST", "warn", lambda r, g: r.update(unit_price=f"{float(r['unit_cost']) * 0.9:.2f}")),
        ("CATEGORY_LOWERCASE", "correct", _mutate("category", lambda c: c.lower())),
    ],
    "orders": [
        ("NEGATIVE_AMOUNT", "reject", _mutate("order_amount", lambda v: f"-{v}")),
        ("ZERO_QUANTITY", "reject", _set(quantity="0")),
        ("INVALID_TIMESTAMP", "reject", _set(order_timestamp="not-a-date")),
        ("FUTURE_TIMESTAMP", "reject", _set(order_timestamp="2099-01-01T00:00:00+00:00")),
        ("MISSING_CUSTOMER", "reject", _set(customer_id="")),
        ("CURRENCY_SYMBOL_AMOUNT", "correct", _mutate("order_amount", _fmt_money)),
        ("MIXED_DATE_FORMAT", "correct", _mutate("order_timestamp", _fmt_dmy_hm)),
        ("STATUS_MESSY_CASE", "correct", _mutate("order_status", lambda s: f" {s.lower()} ")),
        ("ORPHAN_CUSTOMER", "orphan", _set(customer_id="C999999999")),
        ("DUP_CONFLICT", "dup_conflict",
         lambda r, g: r.update(order_status="CANCELLED" if r["order_status"] != "CANCELLED" else "PROCESSING")),
        ("DUP_EXACT", "dup_exact", lambda r, g: None),
    ],
    "payments": [
        ("NEGATIVE_AMOUNT", "reject", _mutate("payment_amount", lambda v: f"-{v}")),
        ("ZERO_AMOUNT", "reject", _set(payment_amount="0")),
        ("INVALID_TIMESTAMP", "reject", _set(payment_timestamp="yesterday")),
        ("INVALID_STATUS", "reject", _set(payment_status="CHARGEBACK_X")),
        ("METHOD_LOWERCASE", "correct", _mutate("payment_method", lambda m: m.lower())),
        ("ORPHAN_ORDER", "orphan", _set(order_id="O999999999")),
        ("DUP_EXACT", "dup_exact", lambda r, g: None),
    ],
    "inventory": [
        ("NEGATIVE_QUANTITY", "reject", _set(on_hand_quantity="-5")),
        ("RESERVED_EXCEEDS_ON_HAND", "warn", lambda r, g: r.update(reserved_quantity=str(int(r["on_hand_quantity"]) + 10))),
    ],
    "shipments": [
        ("INVALID_DELIVERY_DATE", "reject", _set(actual_delivery_date="32/13/2025")),
        ("MIXED_DATE_FORMAT", "correct", _mutate("promised_delivery_date", _fmt_dmy)),
        ("CARRIER_LOWERCASE", "correct", _mutate("carrier", lambda c: c.lower())),
        ("ORPHAN_ORDER", "orphan", _set(order_id="O999999999")),
    ],
    "returns": [
        ("NEGATIVE_REFUND", "reject", _mutate("refund_amount", lambda v: f"-{v}")),
        ("REASON_MESSY_CASE", "correct", _mutate("return_reason", lambda s: f"{s.lower()} ")),
        ("ORPHAN_ORDER", "orphan", _set(order_id="O999999999")),
    ],
    "reviews": [
        ("RATING_OUT_OF_RANGE", "reject", _set(rating="6")),
    ],
}

TABLE_KEYS = {
    "customers": "customer_id", "products": "product_id", "orders": "order_id",
    "payments": "payment_id", "inventory": "inventory_id", "shipments": "shipment_id",
    "returns": "return_id", "reviews": "review_id",
}


def inject_table(src: Path, dst: Path, table: str, rate: float, rng: random.Random) -> dict:
    spec = DEFECTS.get(table, [])
    key_field = TABLE_KEYS[table]
    counts: dict[str, int] = {name: 0 for name, _k, _f in spec}
    kinds = {name: kind for name, kind, _f in spec}
    samples: dict[str, list[dict]] = {name: [] for name, _k, _f in spec}
    extra_rows: list[Row] = []
    rows_in = 0
    with src.open("r", encoding="utf-8", newline="") as fin, dst.open("w", encoding="utf-8", newline="") as fout:
        reader = csv.DictReader(fin)
        writer = csv.DictWriter(fout, fieldnames=reader.fieldnames)
        writer.writeheader()
        for row in reader:
            rows_in += 1
            draw = rng.random()
            threshold = 0.0
            chosen = None
            for name, _kind, fn in spec:
                threshold += rate
                if draw < threshold:
                    chosen = (name, fn)
                    break
            if chosen is None:
                writer.writerow(row)
                continue
            name, fn = chosen
            kind = kinds[name]
            counts[name] += 1
            original = dict(row)
            if kind in ("dup_exact", "dup_conflict"):
                # Original row stays clean; an extra row is appended at the end of the file
                # so "latest wins" resolves to the duplicate.
                writer.writerow(row)
                dup = dict(row)
                fn(dup, rng)
                extra_rows.append(dup)
                changed = {k: dup[k] for k in dup if dup[k] != original[k]}
            else:
                fn(row, rng)
                writer.writerow(row)
                changed = {k: row[k] for k in row if row[k] != original[k]}
            if len(samples[name]) < SAMPLE_LIMIT:
                samples[name].append({
                    "key": original[key_field],
                    "original": {k: original[k] for k in changed},
                    "injected": changed,
                })
        for extra in extra_rows:
            writer.writerow(extra)
    by_kind: dict[str, int] = {}
    for name, count in counts.items():
        by_kind[kinds[name]] = by_kind.get(kinds[name], 0) + count
    return {
        "rows_in": rows_in,
        "rows_out": rows_in + len(extra_rows),
        "defects": counts,
        "kinds": kinds,
        "samples": samples,
        "expected": {
            "silver_quarantined": by_kind.get("reject", 0),
            "silver_corrected": by_kind.get("correct", 0),
            "silver_warned": by_kind.get("warn", 0),
            "orphans": by_kind.get("orphan", 0),
            "exact_duplicate_rows": by_kind.get("dup_exact", 0),
            "conflicting_duplicate_rows": by_kind.get("dup_conflict", 0),
            "distinct_keys": rows_in,
        },
    }


def inject(source: Path, output: Path, rate: float = 0.004, seed: int = 7) -> dict:
    if not 0 < rate < 0.05:
        raise ValueError("rate must be between 0 and 0.05 per defect type")
    if source.resolve() == output.resolve():
        raise ValueError("output must differ from source; the clean dataset is never modified")
    rng = random.Random(seed)
    output.mkdir(parents=True, exist_ok=True)
    tables: dict[str, dict] = {}
    for table in TABLE_KEYS:
        tables[table] = inject_table(source / f"{table}.csv", output / f"{table}.csv", table, rate, rng)
    if (source / "manifest.json").exists():
        shutil.copy(source / "manifest.json", output / "source_manifest.json")
    manifest = {
        "is_synthetic": True,
        "seed": seed,
        "rate_per_defect_type": rate,
        "source": str(source),
        "tables": tables,
        "note": "Each row has at most one injected defect; duplicate rows are appended after the original rows.",
    }
    (output / "defects_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def main() -> None:
    parser = argparse.ArgumentParser(description="Inject known defects into a clean synthetic dataset.")
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--rate", type=float, default=0.004, help="Probability per defect type per row")
    parser.add_argument("--seed", type=int, default=7)
    args = parser.parse_args()
    result = inject(args.source, args.output, args.rate, args.seed)
    for table, info in result["tables"].items():
        print(f"{table}: {info['rows_in']} -> {info['rows_out']} rows; expected {info['expected']}")


if __name__ == "__main__":
    main()
