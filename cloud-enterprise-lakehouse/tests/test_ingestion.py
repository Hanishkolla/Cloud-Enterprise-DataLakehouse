import csv
import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from ingestion.config import IngestionConfig, SourceConfig
from ingestion.pipeline import IngestionError, IngestionPipeline, validate_record

def make_pipeline(tmp_path):
    return IngestionPipeline(IngestionConfig(
        bronze_dir=tmp_path / "bronze",
        state_db=tmp_path / "state.sqlite3",
    ))

def test_csv_ingestion_and_idempotency(tmp_path):
    source_file = tmp_path / "orders.csv"
    source_file.write_text("order_id,amount\nO1,10\nO2,20\n", encoding="utf-8")
    pipeline = make_pipeline(tmp_path)
    source = SourceConfig("orders", "csv", "order_id", path=str(source_file),
                          required_columns=("order_id", "amount"))
    first = pipeline.run(source)
    assert (first["read"], first["written"], first["unchanged"]) == (2, 2, 0)
    second = pipeline.run(source)
    assert (second["read"], second["written"], second["unchanged"]) == (2, 0, 2)
    lines = list((tmp_path / "bronze" / "orders").glob("*.jsonl"))
    assert len(lines) == 1
    assert len(lines[0].read_text().splitlines()) == 2

def test_changed_record_is_reingested(tmp_path):
    path = tmp_path / "customers.csv"
    path.write_text("id,name\n1,Ada\n", encoding="utf-8")
    pipeline = make_pipeline(tmp_path)
    source = SourceConfig("customers", "csv", "id", path=str(path))
    assert pipeline.run(source)["written"] == 1
    path.write_text("id,name\n1,Grace\n", encoding="utf-8")
    result = pipeline.run(source)
    assert result["written"] == 1
    assert result["unchanged"] == 0

def test_missing_primary_key_is_rejected():
    source = SourceConfig("x", "csv", "id", required_columns=("id",))
    with pytest.raises(IngestionError):
        validate_record(source, {"name": "missing id"})

def test_json_nested_records(tmp_path):
    path = tmp_path / "payload.json"
    path.write_text(json.dumps({"data": {"items": [{"id": "a"}, {"id": "b"}]}}))
    pipeline = make_pipeline(tmp_path)
    result = pipeline.run(SourceConfig("json_feed", "json", "id", path=str(path),
                                        records_path="data.items"))
    assert result["written"] == 2

def test_rest_source_local_server(tmp_path):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            body = json.dumps({"results": [{"id": "r1"}, {"id": "r2"}]}).encode()
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        def log_message(self, *_):
            pass
    server = HTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        pipeline = make_pipeline(tmp_path)
        result = pipeline.run(SourceConfig("rest_feed", "rest", "id",
            url=f"http://127.0.0.1:{server.server_port}/api", records_path="results"))
        assert result["written"] == 2
    finally:
        server.shutdown()
        thread.join()


def test_state_is_only_marked_after_bronze_write(tmp_path):
    from ingestion.state import StateStore
    store = StateStore(tmp_path / "state.sqlite3")
    record = {"id": "k1", "value": "v1"}
    assert store.is_unchanged("source", "k1", record) is False
    # A crash before the Bronze write must not mark this record as consumed.
    assert store.is_unchanged("source", "k1", record) is False
    store.mark_written("source", "k1", record)
    assert store.is_unchanged("source", "k1", record) is True
