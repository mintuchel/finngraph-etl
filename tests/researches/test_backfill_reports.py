from __future__ import annotations

from contextlib import contextmanager
from datetime import date, timedelta

import pytest

import pipelines.researches.jobs.backfill_reports as job
from pipelines.common.clients.http import Blocked
from pipelines.common.failures import FailureRateExceeded

TODAY = date(2026, 11, 13)


def _item(nid: int, ticker: str = "005930", write_date: date = TODAY) -> dict:
    return {
        "nid": str(nid),
        "itemCode": ticker,
        "itemName": "삼성전자",
        "brokerCode": "61",
        "brokerName": "iM증권",
        "title": f"리서치 {nid}",
        "content": "<p>본문</p>",
        "writeDate": write_date.isoformat(),
        "readCount": "10",
        "goalPrice": "370000",
        "opinionText": "Buy",
        "opinionType": "buy",
    }


def _detail(nid: int) -> dict:
    return {
        **_item(nid),
        "attachUrl": f"https://stock.pstatic.net/{nid}.pdf",
        "attachName": f"{nid}.pdf",
        "prevGoalPrice": "480000",
        "priceAtWriteDate": "219500",
    }


class _Recorder:
    def __init__(self, lists: dict[str, list[dict] | Exception], existing: set[int]) -> None:
        self.lists = lists
        self.existing = existing
        self.detail_calls: list[int] = []
        self.upserted: list = []
        self.detail_error: Exception | None = None

    def fetch_stock_researches(self, client, ticker):
        result = self.lists[ticker]
        if isinstance(result, Exception):
            raise result
        return result

    def fetch_research(self, client, nid):
        self.detail_calls.append(nid)
        if self.detail_error:
            raise self.detail_error
        return _detail(nid)

    def select_existing_nids(self, conn, nids):
        return {n for n in nids if n in self.existing}

    def upsert_researches(self, conn, stock_ids, rows):
        self.upserted.extend(rows)


@contextmanager
def _dummy_connection():
    yield None


class _DummyClient:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return None


def _patch(monkeypatch, rec: _Recorder, tickers: list[str]) -> None:
    monkeypatch.setattr(job, "connection", _dummy_connection)
    monkeypatch.setattr(job, "HttpClient", _DummyClient)
    monkeypatch.setattr(job, "select_stock_ids", lambda conn, t: {x: i for i, x in enumerate(t)})
    monkeypatch.setattr(job, "fetch_stock_researches", rec.fetch_stock_researches)
    monkeypatch.setattr(job, "fetch_research", rec.fetch_research)
    monkeypatch.setattr(job, "select_existing_nids", rec.select_existing_nids)
    monkeypatch.setattr(job, "upsert_researches", rec.upsert_researches)
    monkeypatch.setattr(job, "today", lambda: TODAY)


def test_run_skips_existing_nids_and_old_rows(monkeypatch):
    rec = _Recorder(
        {
            "005930": [
                _item(1),
                _item(2),
                _item(3, write_date=TODAY - timedelta(days=3 * 365)),
            ]
        },
        existing={1},
    )
    _patch(monkeypatch, rec, ["005930"])

    loaded = job.backfill_reports(tickers=["005930"])

    assert loaded == 1
    assert rec.detail_calls == [2]
    assert [r.nid for r in rec.upserted] == [2]
    assert rec.upserted[0].attach_url.endswith("2.pdf")
    assert rec.upserted[0].body == "본문"


def test_detail_failure_is_not_saved_and_fails_on_the_rate(monkeypatch):
    rec = _Recorder({"005930": [_item(5)]}, existing=set())
    rec.detail_error = RuntimeError("500")
    _patch(monkeypatch, rec, ["005930"])

    with pytest.raises(FailureRateExceeded):
        job.backfill_reports(tickers=["005930"])

    assert rec.upserted == []


def test_detail_failures_below_the_threshold_do_not_fail_the_run(monkeypatch):
    rec = _Recorder({"005930": [_item(n) for n in range(1, 21)]}, existing=set())
    _patch(monkeypatch, rec, ["005930"])
    fetch = rec.fetch_research

    def fail_one(client, nid):
        if nid == 3:
            raise RuntimeError("500")
        return fetch(client, nid)

    monkeypatch.setattr(job, "fetch_research", fail_one)

    assert job.backfill_reports(tickers=["005930"]) == 19
    assert 3 not in {r.nid for r in rec.upserted}


def test_run_reraises_blocked(monkeypatch):
    rec = _Recorder({"005930": Blocked("403")}, existing=set())
    _patch(monkeypatch, rec, ["005930"])

    with pytest.raises(Blocked):
        job.backfill_reports(tickers=["005930"])


def test_run_fails_when_failure_rate_exceeded(monkeypatch):
    rec = _Recorder({"005930": RuntimeError("boom"), "000660": [_item(7, "000660")]}, set())
    _patch(monkeypatch, rec, ["005930", "000660"])

    with pytest.raises(FailureRateExceeded):
        job.backfill_reports(tickers=["005930", "000660"])
    assert [r.nid for r in rec.upserted] == [7]
