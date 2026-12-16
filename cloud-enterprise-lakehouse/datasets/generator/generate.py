"""Streaming synthetic e-commerce dataset generator.

Writes CSV files in bounded batches. Generated data is fictional and is not
associated with Amazon or any real company's private systems.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Iterable

try:
    from faker import Faker
except ImportError as exc:  # pragma: no cover - friendly CLI error
    raise SystemExit("Install generator dependencies: pip install -r datasets/generator/requirements.txt") from exc

fake = Faker()
CATEGORIES = ["Electronics", "Home", "Fashion", "Books", "Beauty", "Sports", "Grocery", "Toys"]
PAYMENT_METHODS = ["CARD", "UPI", "NETBANKING", "WALLET", "COD"]
PAYMENT_STATUSES = ["CAPTURED", "FAILED", "PENDING", "REFUNDED"]
ORDER_STATUSES = ["PLACED", "PROCESSING", "SHIPPED", "DELIVERED", "CANCELLED"]
SHIPMENT_STATUSES = ["LABEL_CREATED", "IN_TRANSIT", "OUT_FOR_DELIVERY", "DELIVERED", "DELAYED"]
RETURN_REASONS = ["DAMAGED", "WRONG_ITEM", "SIZE_ISSUE", "NOT_AS_EXPECTED", "OTHER"]
CITIES = [
    ("Hyderabad", "Telangana"), ("Bengaluru", "Karnataka"),
    ("Chennai", "Tamil Nadu"), ("Mumbai", "Maharashtra"),
    ("Pune", "Maharashtra"), ("Delhi", "Delhi"),
    ("Kolkata", "West Bengal"), ("Visakhapatnam", "Andhra Pradesh"),
    ("Vijayawada", "Andhra Pradesh"), ("Kochi", "Kerala"),
]


def stable_id(prefix: str, number: int) -> str:
    return f"{prefix}{number:09d}"


def write_csv(path: Path, fieldnames: list[str], rows: Iterable[dict]) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    count = 0
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        for row in rows:
            writer.writerow(row)
            count += 1
    return count


def batched(factory, total: int, batch_size: int):
    """Yield bounded batches from a row factory."""
    for start in range(0, total, batch_size):
        end = min(start + batch_size, total)
        yield (factory(i) for i in range(start, end))


def generate(output: Path, orders: int, customers: int, products: int,
             batch_size: int, seed: int) -> dict:
    if min(orders, customers, products, batch_size) <= 0:
        raise ValueError("orders, customers, products, and batch_size must be positive")
    if customers > orders * 5:
        raise ValueError("customers cannot exceed 5x orders for this generator's referential model")

    random.seed(seed)
    Faker.seed(seed)
    fake.seed_instance(seed)
    output.mkdir(parents=True, exist_ok=True)
    started = time.perf_counter()
    counts: dict[str, int] = {}

    def customer_row(i):
        city, state = random.choice(CITIES)
        return {
            "customer_id": stable_id("C", i + 1),
            "full_name": fake.name(),
            "email": f"customer{i+1}@example.test",
            "phone": f"+91{random.randint(6000000000, 9999999999)}",
            "city": city, "state": state,
            "signup_date": (datetime(2021, 1, 1) + timedelta(days=random.randint(0, 1094))).date().isoformat(),
            "customer_segment": random.choice(["NEW", "REGULAR", "PREMIUM"]),
            "is_active": random.choices(["true", "false"], weights=[95, 5])[0],
        }

    counts["customers"] = write_csv(
        output / "customers.csv",
        ["customer_id","full_name","email","phone","city","state","signup_date","customer_segment","is_active"],
        (row for batch in batched(customer_row, customers, batch_size) for row in batch),
    )

    catalog = {}

    def product_row(i):
        category = random.choice(CATEGORIES)
        cost = round(random.uniform(30, 50000), 2)
        price = round(cost * random.uniform(1.08, 1.85), 2)
        catalog[i + 1] = (cost, price)
        return {
            "product_id": stable_id("P", i + 1),
            "product_name": f"{fake.word().title()} {fake.word().title()} {category[:-1] if category.endswith('s') else category}",
            "category": category, "unit_cost": cost, "unit_price": price,
            "sku": f"SKU-{i+1:08d}", "is_active": random.choices(["true","false"], [97,3])[0],
        }

    counts["products"] = write_csv(
        output / "products.csv",
        ["product_id","product_name","category","unit_cost","unit_price","sku","is_active"],
        (row for batch in batched(product_row, products, batch_size) for row in batch),
    )

    # Deterministic date window keeps the generated event history reproducible.
    base_time = datetime(2024, 1, 1, tzinfo=timezone.utc)

    def order_row(i):
        rng = random.Random(f"{seed}:order:{i}")
        customer_no = rng.randint(1, customers)
        product_no = rng.randint(1, products)
        quantity = rng.randint(1, 5)
        cost, unit_price = catalog[product_no]
        discount = int(rng.uniform(0, min(0.25, max(0, 1 - cost / unit_price))) * 100) / 100
        amount = round(quantity * unit_price * (1 - discount), 2)
        created = base_time + timedelta(minutes=rng.randint(0, 60 * 24 * 900))
        city, state = rng.choice(CITIES)
        return {
            "order_id": stable_id("O", i + 1),
            "customer_id": stable_id("C", customer_no),
            "product_id": stable_id("P", product_no),
            "order_timestamp": created.isoformat(),
            "quantity": quantity, "unit_price": unit_price,
            "discount_pct": discount, "order_amount": amount,
            "currency": "INR", "order_status": rng.choices(ORDER_STATUSES, [3, 4, 8, 80, 5])[0],
            "shipping_city": city, "shipping_state": state,
        }

    counts["orders"] = write_csv(
        output / "orders.csv",
        ["order_id","customer_id","product_id","order_timestamp","quantity","unit_price","discount_pct","order_amount","currency","order_status","shipping_city","shipping_state"],
        (row for batch in batched(order_row, orders, batch_size) for row in batch),
    )

    def payment_row(i):
        order_no = i + 1
        order = order_row(i)
        amount = order["order_amount"]
        status = {"CANCELLED": "FAILED", "PLACED": "PENDING"}.get(order["order_status"], "CAPTURED")
        return {
            "payment_id": stable_id("PAY", order_no),
            "order_id": stable_id("O", order_no),
            "payment_timestamp": (datetime.fromisoformat(order["order_timestamp"]) + timedelta(minutes=5)).isoformat(),
            "payment_method": random.choice(PAYMENT_METHODS),
            "payment_amount": amount, "currency": "INR",
            "payment_status": status,
            "transaction_reference": hashlib.sha256(f"{seed}:{order_no}:txn".encode()).hexdigest()[:24],
        }

    counts["payments"] = write_csv(
        output / "payments.csv",
        ["payment_id","order_id","payment_timestamp","payment_method","payment_amount","currency","payment_status","transaction_reference"],
        (row for batch in batched(payment_row, orders, batch_size) for row in batch),
    )

    def inventory_row(i):
        on_hand = random.randint(0, 2500)
        return {
            "inventory_id": stable_id("INV", i + 1),
            "product_id": stable_id("P", i + 1),
            "warehouse_code": f"WH-{(i % 12) + 1:02d}",
            "on_hand_quantity": on_hand,
            "reserved_quantity": random.randint(0, min(100, on_hand)),
            "reorder_level": random.randint(20, 200),
            "snapshot_date": "2026-12-01",
        }

    counts["inventory"] = write_csv(
        output / "inventory.csv",
        ["inventory_id","product_id","warehouse_code","on_hand_quantity","reserved_quantity","reorder_level","snapshot_date"],
        (row for batch in batched(inventory_row, products, batch_size) for row in batch),
    )

    def shipment_row(i):
        order_no = i + 1
        order = order_row(i)
        if order["order_status"] not in ("SHIPPED", "DELIVERED"):
            return None
        dispatched = datetime.fromisoformat(order["order_timestamp"]) + timedelta(hours=24)
        promised = dispatched + timedelta(days=random.randint(2, 7))
        delivered = promised + timedelta(days=random.Random(f"{seed}:delivery:{i}").randint(-2, 5))
        return {
            "shipment_id": stable_id("SHP", order_no),
            "order_id": stable_id("O", order_no),
            "carrier": random.choice(["BlueDart", "Delhivery", "DTDC", "India Post", "Ecom Express"]),
            "shipped_at": dispatched.isoformat(),
            "promised_delivery_date": promised.date().isoformat(),
            "actual_delivery_date": delivered.date().isoformat() if order["order_status"] == "DELIVERED" else "",
            "shipment_status": "DELIVERED" if order["order_status"] == "DELIVERED" else "IN_TRANSIT",
        }

    counts["shipments"] = write_csv(
        output / "shipments.csv",
        ["shipment_id","order_id","carrier","shipped_at","promised_delivery_date","actual_delivery_date","shipment_status"],
        (row for batch in batched(shipment_row, orders, batch_size) for row in batch if row is not None),
    )

    def return_row(i):
        order_no = i + 1
        order = order_row(i)
        if order["order_status"] != "DELIVERED" or random.random() > 0.08:
            return None
        return {
            "return_id": stable_id("RET", order_no),
            "order_id": stable_id("O", order_no),
            "return_timestamp": (datetime.fromisoformat(order["order_timestamp"]) + timedelta(days=20)).isoformat(),
            "return_reason": random.choice(RETURN_REASONS),
            "refund_amount": order["order_amount"],
            "return_status": random.choice(["REQUESTED","APPROVED","REJECTED","REFUNDED"]),
        }

    def non_null_rows(factory, total):
        for batch in batched(factory, total, batch_size):
            for row in batch:
                if row is not None:
                    yield row

    counts["returns"] = write_csv(
        output / "returns.csv",
        ["return_id","order_id","return_timestamp","return_reason","refund_amount","return_status"],
        non_null_rows(return_row, orders),
    )

    def review_row(i):
        order_no = i + 1
        order = order_row(i)
        if order["order_status"] != "DELIVERED" or random.random() > 0.35:
            return None
        return {
            "review_id": stable_id("REV", order_no),
            "order_id": stable_id("O", order_no),
            "customer_id": order["customer_id"],
            "product_id": order["product_id"],
            "rating": random.randint(1, 5),
            "review_text": fake.sentence(nb_words=10),
            "review_timestamp": (datetime.fromisoformat(order["order_timestamp"]) + timedelta(days=20)).isoformat(),
        }

    counts["reviews"] = write_csv(
        output / "reviews.csv",
        ["review_id","order_id","customer_id","product_id","rating","review_text","review_timestamp"],
        non_null_rows(review_row, orders),
    )

    elapsed = round(time.perf_counter() - started, 3)
    manifest = {
        "dataset_name": "synthetic_ecommerce_demo",
        "is_synthetic": True,
        "seed": seed,
        "generated_at_utc": datetime.now(timezone.utc).isoformat(),
        "requested_orders": orders,
        "batch_size": batch_size,
        "record_counts": counts,
        "total_records": sum(counts.values()),
        "generation_seconds": elapsed,
        "files": {name: f"{name}.csv" for name in counts},
        "disclaimer": "Fictional synthetic data; not Amazon data or any real company's internal data.",
    }
    (output / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest


def main():
    parser = argparse.ArgumentParser(description="Generate reproducible synthetic e-commerce CSV datasets.")
    parser.add_argument("--output", type=Path, default=Path("datasets/generated"))
    parser.add_argument("--orders", type=int, default=1_000_000, help="Number of order records (default: 1,000,000)")
    parser.add_argument("--customers", type=int, default=200_000)
    parser.add_argument("--products", type=int, default=10_000)
    parser.add_argument("--batch-size", type=int, default=10_000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    result = generate(args.output, args.orders, args.customers, args.products, args.batch_size, args.seed)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
