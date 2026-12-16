"""CLI: python -m lakehouse.cli <command> [options]

Commands: ingest, bronze, silver, gold, run, reconcile, snapshot, history, optimize
"""
from __future__ import annotations

import argparse
import json
import logging
from datetime import datetime
from pathlib import Path

from . import delta_io, pipeline, silver
from .config import LakehouseConfig
from .meta import MetaStore
from .reconcile import run_checks
from .sources import ingest_directory


def main() -> None:
    parser = argparse.ArgumentParser(prog="lakehouse", description=__doc__)
    parser.add_argument("command", choices=["ingest", "bronze", "silver", "gold", "run", "reconcile",
                                            "snapshot", "history", "optimize"])
    parser.add_argument("--dataset", type=Path, help="Directory of <entity>.csv files (ingest/run)")
    parser.add_argument("--ingestion-dir", type=Path, default=Path("data/bronze"))
    parser.add_argument("--state-db", type=Path, default=Path("data/ingestion_state.sqlite3"))
    parser.add_argument("--lake-dir", type=Path, default=Path("data/lake"))
    parser.add_argument("--memory-limit", default="1GB")
    parser.add_argument("--threads", type=int, default=2)
    parser.add_argument("--full-refresh", action="store_true", help="Ignore watermarks and rebuild")
    parser.add_argument("--as-of", help="SCD2 effective timestamp (ISO-8601); default now")
    parser.add_argument("--table", help="Table path relative to the lake dir, e.g. silver/orders (history)")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    config = LakehouseConfig(ingestion_dir=args.ingestion_dir, lake_dir=args.lake_dir,
                             memory_limit=args.memory_limit, threads=args.threads)
    meta = MetaStore(config)
    as_of = datetime.fromisoformat(args.as_of) if args.as_of else None
    run_id = pipeline.new_run_id()

    if args.command in ("ingest", "run"):
        if not args.dataset:
            parser.error("--dataset is required")
        print(json.dumps(ingest_directory(args.dataset, args.ingestion_dir, args.state_db), indent=2))
    if args.command == "ingest":
        return
    if args.command == "run":
        print(json.dumps(pipeline.run_all(config, as_of, args.full_refresh), indent=2, default=str))
    elif args.command == "bronze":
        print(json.dumps(pipeline.run_bronze(config, meta, run_id), indent=2))
    elif args.command == "silver":
        print(json.dumps(silver.run_all(config, meta, run_id, None, args.full_refresh), indent=2, default=str))
    elif args.command == "gold":
        print(json.dumps(pipeline.run_gold(config, meta, run_id, as_of, args.full_refresh), indent=2, default=str))
    elif args.command == "reconcile":
        checks = run_checks(config)
        for c in checks:
            print(("PASS " if c["passed"] else "FAIL ") + c["name"] + " - " + c["detail"])
        failed = [c for c in checks if not c["passed"]]
        print(f"{len(checks) - len(failed)}/{len(checks)} checks passed")
        raise SystemExit(1 if failed else 0)
    elif args.command == "snapshot":
        print(json.dumps(meta.snapshot(), indent=2, default=str))
    elif args.command == "history":
        if not args.table:
            parser.error("--table is required")
        layer, name = args.table.split("/", 1)
        print(json.dumps(delta_io.history(config.table_path(layer, name)), indent=2, default=str))
    elif args.command == "optimize":
        for layer in ("bronze", "silver", "gold"):
            root = Path(config.lake_dir) / layer
            for d in sorted(p for p in root.iterdir() if p.is_dir()) if root.exists() else []:
                if delta_io.exists(str(d)):
                    print(layer, d.name, delta_io.optimize(str(d)))


def _entry() -> None:
    try:
        main()
    finally:
        # best effort: remove DuckDB scratch files of the lake dir given on the command line
        import sys
        if "--lake-dir" in sys.argv:
            delta_io.cleanup(LakehouseConfig(lake_dir=Path(sys.argv[sys.argv.index("--lake-dir") + 1])))
        else:
            delta_io.cleanup(LakehouseConfig())


if __name__ == "__main__":
    _entry()
