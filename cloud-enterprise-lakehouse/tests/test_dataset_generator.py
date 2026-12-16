import csv
import json
from pathlib import Path

from datasets.generator.generate import generate


def test_generator_creates_expected_tables_and_manifest(tmp_path: Path):
    result = generate(tmp_path, orders=120, customers=30, products=12, batch_size=17, seed=7)

    expected = {"customers", "products", "orders", "payments", "inventory", "shipments", "returns", "reviews"}
    assert expected.issubset(result["record_counts"])
    assert result["record_counts"]["orders"] == 120
    assert result["record_counts"]["payments"] == 120
    assert result["record_counts"]["customers"] == 30
    assert result["record_counts"]["products"] == 12
    assert result["is_synthetic"] is True

    with (tmp_path / "orders.csv").open(encoding="utf-8") as handle:
        rows = list(csv.DictReader(handle))
    assert len(rows) == 120
    assert rows[0]["order_id"].startswith("O")
    assert rows[0]["customer_id"].startswith("C")

    manifest = json.loads((tmp_path / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["total_records"] == sum(manifest["record_counts"].values())


def test_generator_rejects_invalid_batch_size(tmp_path: Path):
    import pytest
    with pytest.raises(ValueError):
        generate(tmp_path, orders=10, customers=5, products=2, batch_size=0, seed=1)
