"""Source contracts (primary keys, required columns) for the eight e-commerce feeds."""
from __future__ import annotations

from pathlib import Path

from ingestion.config import IngestionConfig, SourceConfig
from ingestion.pipeline import IngestionPipeline

SOURCES: dict[str, tuple[str, tuple[str, ...]]] = {
    "customers": ("customer_id", ("customer_id", "email")),
    "products": ("product_id", ("product_id", "unit_price")),
    "orders": ("order_id", ("order_id", "customer_id", "product_id", "order_amount")),
    "payments": ("payment_id", ("payment_id", "order_id", "payment_amount")),
    "inventory": ("inventory_id", ("inventory_id", "product_id")),
    "shipments": ("shipment_id", ("shipment_id", "order_id")),
    "returns": ("return_id", ("return_id", "order_id")),
    "reviews": ("review_id", ("review_id", "order_id")),
}


def ingest_directory(dataset_dir: Path, bronze_dir: Path, state_db: Path,
                     entities: list[str] | None = None, batch_size: int = 10_000) -> list[dict]:
    """Run the Milestone 3 ingestion framework over a directory of ``<entity>.csv`` files."""
    pipeline = IngestionPipeline(IngestionConfig(bronze_dir=Path(bronze_dir), state_db=Path(state_db)))
    results = []
    for entity in entities or list(SOURCES):
        key, required = SOURCES[entity]
        results.append(pipeline.run(SourceConfig(
            name=entity, kind="csv", primary_key=key, path=str(Path(dataset_dir) / f"{entity}.csv"),
            required_columns=required, batch_size=batch_size)))
    pipeline.state.close()
    return results
