"""Configuration objects for source ingestion."""
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

@dataclass
class SourceConfig:
    name: str
    kind: str
    primary_key: str
    path: str | None = None
    url: str | None = None
    query: str | None = None
    records_path: str | None = None
    headers: dict[str, str] = field(default_factory=dict)
    params: dict[str, Any] = field(default_factory=dict)
    required_columns: tuple[str, ...] = ()
    max_retries: int = 3
    timeout_seconds: int = 20
    batch_size: int = 1000

@dataclass
class IngestionConfig:
    bronze_dir: Path = Path("data/bronze")
    state_db: Path = Path("data/ingestion_state.sqlite3")
