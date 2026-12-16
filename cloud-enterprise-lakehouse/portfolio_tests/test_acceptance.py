from enterprise.pipeline import commands, STAGE_NAMES
from pathlib import Path

def test_stage_order_matches_airflow():
    plan=commands('data/source')
    assert tuple(n for n,_ in plan)==STAGE_NAMES
    assert STAGE_NAMES[-1]=='acceptance'

def test_pinned_daily_timezone():
    for p in ('dashboards/reporting.sql','dbt/models/daily_sales.sql','forecasting/engine.py'):
        assert "time zone 'utc'" in Path(p).read_text().lower()
