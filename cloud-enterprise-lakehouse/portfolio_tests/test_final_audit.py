from backend.app.portfolio import jobs
from fastapi import HTTPException
import pytest

def test_history_invalid_encoding(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    p=tmp_path/'data/monitoring/jobs.jsonl'; p.parent.mkdir(parents=True)
    p.write_bytes(b'\xff\n{"stage":"valid"}\n')
    assert jobs('engineer') == {'jobs':[{'stage':'valid'}], 'skipped_invalid_records':1}

def test_history_unreadable(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path/'data/monitoring/jobs.jsonl').mkdir(parents=True)
    with pytest.raises(HTTPException) as exc: jobs('engineer')
    assert exc.value.status_code == 503
