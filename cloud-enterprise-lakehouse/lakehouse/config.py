"""Lakehouse configuration and storage layout."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

LAYERS = ("bronze", "silver", "quarantine", "gold", "_meta")


@dataclass(frozen=True)
class LakehouseConfig:
    """Paths and resource limits.

    ``ingestion_dir`` is where the Milestone 3 ingestion framework writes its
    append-only JSONL files. ``lake_dir`` holds one Delta table per directory:

        <lake_dir>/bronze/<entity>       raw payloads + ingestion metadata
        <lake_dir>/silver/<entity>       cleaned, typed, deduplicated
        <lake_dir>/quarantine/<entity>   rejected records with reasons
        <lake_dir>/gold/<table>          star-schema facts and dimensions
        <lake_dir>/_meta/<table>         run log, watermarks, drift, snapshots
    """

    ingestion_dir: Path = Path("data/bronze")
    lake_dir: Path = Path("data/lake")
    memory_limit: str = "1GB"
    threads: int = 2
    batch_rows: int = 50_000

    def table_path(self, layer: str, name: str) -> str:
        if layer not in LAYERS:
            raise ValueError(f"Unknown layer {layer!r}")
        return str(Path(self.lake_dir) / layer / name)

    @property
    def tmp_dir(self) -> Path:
        path = Path(self.lake_dir) / "_tmp"
        path.mkdir(parents=True, exist_ok=True)
        return path
