"""Source readers for CSV, JSON, REST and PostgreSQL."""
import csv
import json
import time
from pathlib import Path
from typing import Any, Iterator
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen
from urllib.parse import urlencode, urlsplit, urlunsplit, parse_qsl

from .config import SourceConfig

def _walk_path(value: Any, dotted_path: str | None) -> Any:
    if not dotted_path:
        return value
    current = value
    for part in dotted_path.split("."):
        if isinstance(current, dict):
            current = current[part]
        else:
            raise ValueError(f"Cannot resolve records_path segment {part!r}")
    return current

def read_csv(config: SourceConfig) -> Iterator[dict[str, Any]]:
    if not config.path:
        raise ValueError("CSV source requires path")
    with Path(config.path).open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        if not reader.fieldnames:
            raise ValueError(f"{config.name}: CSV has no header row")
        for row in reader:
            yield dict(row)

def read_json(config: SourceConfig) -> Iterator[dict[str, Any]]:
    if not config.path:
        raise ValueError("JSON source requires path")
    with Path(config.path).open("r", encoding="utf-8") as handle:
        payload = json.load(handle)
    records = _walk_path(payload, config.records_path)
    if isinstance(records, dict):
        records = [records]
    if not isinstance(records, list):
        raise ValueError("JSON records must be an object or array")
    for row in records:
        if not isinstance(row, dict):
            raise ValueError("Every JSON record must be an object")
        yield row

def read_rest(config: SourceConfig) -> Iterator[dict[str, Any]]:
    if not config.url:
        raise ValueError("REST source requires url")
    attempt = 0
    while True:
        parts = urlsplit(config.url)
        query = parse_qsl(parts.query, keep_blank_values=True) + list(config.params.items())
        request_url = urlunsplit((parts.scheme, parts.netloc, parts.path, urlencode(query), parts.fragment))
        request = Request(request_url, headers={"Accept": "application/json", **config.headers})
        try:
            with urlopen(request, timeout=config.timeout_seconds) as response:
                payload = json.loads(response.read().decode("utf-8"))
            records = _walk_path(payload, config.records_path)
            if isinstance(records, dict):
                records = [records]
            if not isinstance(records, list):
                raise ValueError("REST response records must be an object or array")
            for row in records:
                if not isinstance(row, dict):
                    raise ValueError("REST records must be JSON objects")
                yield row
            return
        except (HTTPError, URLError, TimeoutError) as exc:
            attempt += 1
            if attempt > config.max_retries:
                raise RuntimeError(f"{config.name}: REST request failed after {attempt} attempts: {exc}") from exc
            time.sleep(min(2 ** (attempt - 1), 8))

def read_postgres(config: SourceConfig) -> Iterator[dict[str, Any]]:
    if not config.query:
        raise ValueError("PostgreSQL source requires a SELECT query")
    try:
        import psycopg
    except ImportError as exc:
        raise RuntimeError("Install backend requirements to read PostgreSQL sources") from exc
    import os
    dsn = os.getenv("SOURCE_POSTGRES_DSN")
    if not dsn:
        raise RuntimeError("Set SOURCE_POSTGRES_DSN to enable PostgreSQL ingestion")
    if not config.query.lstrip().lower().startswith("select"):
        raise ValueError("Only SELECT queries are allowed for PostgreSQL ingestion")
    with psycopg.connect(dsn, connect_timeout=10) as conn:
        with conn.cursor() as cur:
            cur.execute("SET TRANSACTION READ ONLY")
            cur.execute(config.query)
            columns = [column.name for column in cur.description]
            while rows := cur.fetchmany(config.batch_size):
                for row in rows:
                    yield dict(zip(columns, row))

def read_source(config: SourceConfig) -> Iterator[dict[str, Any]]:
    readers = {"csv": read_csv, "json": read_json, "rest": read_rest, "postgres": read_postgres}
    if config.kind not in readers:
        raise ValueError(f"Unsupported source kind: {config.kind}")
    yield from readers[config.kind](config)
