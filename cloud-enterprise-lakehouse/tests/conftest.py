"""Shared fixtures: a dirty dataset with a known-defect manifest, ingested once per module."""
import json
from pathlib import Path

import pytest

from datasets.generator.inject_defects import inject
from lakehouse import pipeline
from lakehouse.config import LakehouseConfig
from lakehouse.sources import ingest_directory

CLEAN = Path(__file__).resolve().parent.parent / "datasets" / "smoke"


@pytest.fixture(scope="module")
def world(tmp_path_factory):
    """Clean smoke data -> inject defects (seeded) -> ingest -> Bronze/Silver/Gold."""
    root = tmp_path_factory.mktemp("lake_world")
    manifest = inject(CLEAN, root / "dirty", rate=0.02, seed=7)
    ingest_results = ingest_directory(root / "dirty", root / "ingest", root / "state.sqlite3")
    config = LakehouseConfig(ingestion_dir=root / "ingest", lake_dir=root / "lake")
    result = pipeline.run_all(config)
    return {"root": root, "config": config, "manifest": manifest["tables"], "result": result,
            "ingest": {r["source"]: r for r in ingest_results}}


def read(config, layer, name, where=""):
    """Rows of a Delta table as dicts (test helper)."""
    from lakehouse import delta_io
    con = delta_io.connect(config, "test_read")
    try:
        delta_io.register(con, "t", config.table_path(layer, name))
        cur = con.execute(f"SELECT * FROM t {where}")
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]
    finally:
        con.close()
