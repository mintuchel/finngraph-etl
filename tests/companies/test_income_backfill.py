from __future__ import annotations

import json
from pathlib import Path

import pytest

import pipelines.companies.jobs.backfill_income_statements as income_job
import pipelines.companies.jobs.company_chunks as chunks_mod
from pipelines.common.clients.http import Blocked
from pipelines.companies.models import CompanyTarget

FIXTURE = Path(__file__).parents[1] / "fixtures" / "stockplus" / "statements_005930.json"
TARGETS = [
    CompanyTarget(company_id=1, ticker="005930", corp_code="00126380"),
    CompanyTarget(company_id=2, ticker="035420", corp_code="00266961"),
    CompanyTarget(company_id=3, ticker="000660", corp_code="00164779"),
]


class _DummyConn:
    def __enter__(self):
        return None

    def __exit__(self, *exc_info):
        return False


def test_run_commits_each_company_before_blocked(monkeypatch):
    def fake_fetch(client, ticker):
        if ticker == "035420":
            raise Blocked("403 /statements")
        return json.loads(FIXTURE.read_text())

    loaded: list = []
    monkeypatch.setattr(income_job, "fetch_statements", fake_fetch)
    monkeypatch.setattr(income_job, "select_company_targets", lambda conn, tickers: TARGETS[:2])
    monkeypatch.setattr(
        income_job, "upsert_income_statements", lambda conn, rows: loaded.extend(rows)
    )
    monkeypatch.setattr(income_job, "connection", lambda: _DummyConn())

    with pytest.raises(Blocked):
        income_job.backfill_income_statements()

    assert {r.company_id for r in loaded} == {1}
    assert len(loaded) > 0


def test_company_ticker_chunks_split_sorted(monkeypatch):
    monkeypatch.setattr(chunks_mod, "connection", lambda: _DummyConn())
    monkeypatch.setattr(chunks_mod, "select_company_targets", lambda conn: TARGETS)
    monkeypatch.setattr(
        chunks_mod, "select_company_targets_without_fundamentals", lambda conn: TARGETS
    )

    assert chunks_mod.company_ticker_chunks(size=2) == [["000660", "005930"], ["035420"]]
