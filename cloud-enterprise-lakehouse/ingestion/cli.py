"""CLI entry point: python -m ingestion.cli <config.json>."""
import argparse
import json
import logging
from pathlib import Path

from .config import IngestionConfig, SourceConfig
from .pipeline import IngestionPipeline

def main():
    parser = argparse.ArgumentParser(description="Ingest a configured source into Bronze JSONL")
    parser.add_argument("config", help="Path to JSON ingestion configuration")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    payload = json.loads(Path(args.config).read_text(encoding="utf-8"))
    ingestion = payload.get("ingestion", {})
    pipeline = IngestionPipeline(IngestionConfig(
        bronze_dir=Path(ingestion.get("bronze_dir", "data/bronze")),
        state_db=Path(ingestion.get("state_db", "data/ingestion_state.sqlite3")),
    ))
    results = []
    for item in payload["sources"]:
        item["required_columns"] = tuple(item.get("required_columns", []))
        results.append(pipeline.run(SourceConfig(**item)))
    print(json.dumps(results, indent=2))
if __name__ == "__main__":
    main()
