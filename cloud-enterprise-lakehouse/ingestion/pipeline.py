"""Validated, incremental ingestion into append-only Bronze JSONL files."""
import json
import logging
import re
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import IngestionConfig, SourceConfig
from .sources import read_source
from .state import StateStore

logger = logging.getLogger("lakehouse.ingestion")
SAFE_NAME = re.compile(r"^[A-Za-z0-9_-]+$")

class IngestionError(ValueError):
    pass

def validate_record(config: SourceConfig, record: dict[str, Any]) -> None:
    missing = [column for column in config.required_columns if column not in record]
    if missing:
        raise IngestionError(f"{config.name}: missing required columns {missing}")
    if config.primary_key not in record or record[config.primary_key] in (None, ""):
        raise IngestionError(f"{config.name}: missing primary key {config.primary_key!r}")

class IngestionPipeline:
    def __init__(self, config: IngestionConfig):
        self.config = config
        self.state = StateStore(config.state_db)
        self.config.bronze_dir.mkdir(parents=True, exist_ok=True)

    def run(self, source: SourceConfig) -> dict[str, Any]:
        if not SAFE_NAME.fullmatch(source.name):
            raise ValueError("Source name may contain only letters, numbers, '_' and '-'")
        started = datetime.now(timezone.utc)
        run_id = started.strftime("%Y%m%dT%H%M%S%fZ")
        output = self.config.bronze_dir / source.name / f"run={run_id}.jsonl"
        output.parent.mkdir(parents=True, exist_ok=True)
        read_count = written_count = unchanged_count = invalid_count = 0
        errors: list[str] = []
        try:
            with output.open("w", encoding="utf-8") as handle:
                for record in read_source(source):
                    read_count += 1
                    try:
                        validate_record(source, record)
                        key = str(record[source.primary_key])
                        if not self.state.is_unchanged(source.name, key, record):
                            envelope = {
                                "_ingested_at": datetime.now(timezone.utc).isoformat(),
                                "_source": source.name,
                                "_record_key": key,
                                "_run_id": run_id,
                                "data": record,
                            }
                            handle.write(json.dumps(envelope, default=str, ensure_ascii=False) + "\n")
                            self.state.mark_written(source.name, key, record)
                            written_count += 1
                            if written_count % max(source.batch_size, 1) == 0:
                                # Durable order: Bronze bytes first, state second. A crash
                                # in between re-ingests at most one batch (at-least-once);
                                # Silver deduplicates by key.
                                handle.flush()
                                self.state.commit()
                        else:
                            unchanged_count += 1
                    except IngestionError as exc:
                        invalid_count += 1
                        errors.append(str(exc))
                        logger.warning("%s", exc)
            checkpoint = datetime.now(timezone.utc).isoformat()
            self.state.set_checkpoint(source.name, checkpoint)
            self.state.commit()
        except Exception:
            # Preserve diagnostic partial output, but do not advance checkpoint.
            # The Bronze handle is closed (flushed) before this point, so committing
            # the pending record state keeps state and file consistent.
            self.state.commit()
            logger.exception("Ingestion failed for source %s", source.name)
            raise
        if written_count == 0:
            output.unlink(missing_ok=True)
            output_path = None
        else:
            output_path = str(output)
        return {
            "source": source.name,
            "run_id": run_id,
            "read": read_count,
            "written": written_count,
            "unchanged": unchanged_count,
            "invalid": invalid_count,
            "errors": errors[:20],
            "bronze_file": output_path,
            "checkpoint": self.state.get_checkpoint(source.name),
            "duration_seconds": round((datetime.now(timezone.utc) - started).total_seconds(), 4),
        }
