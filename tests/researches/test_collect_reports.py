from __future__ import annotations

from contextlib import contextmanager
from datetime import date, timedelta

import pytest

import pipelines.researches.jobs.collect_reports as job

TODAY = date(2026, 11, 13)
SINCE = TODAY - timedelta(days=1)


def _item(nid: int, ticker: str = "005930", write_date: date = TODAY) -> dict:
    return {
        "nid": str(nid),
        "itemCode": ticker,
        "itemName": "x",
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


class _Recorder:
    def __init__(self, pages: list[tuple[list[dict], bool]], existing: set[int]) -> None:
        self.pages = pages
        self.existing = existing
        self.page_calls: list[int] = []
        self.detail_calls: list[int] = []
        self.upserted: list = []
        self.detail_errors: set[int] = set()

    def fetch_recent_researches(self, client, index):
        self.page_calls.append(index)
        return self.pages[min(index, len(self.pages) - 1)]

    def fetch_research(self, client, nid):
        self.detail_calls.append(nid)
        if nid in self.detail_errors:
            raise RuntimeError("500")
        return {**_item(nid), "attachUrl": "u.pdf", "attachName": "u.pdf"}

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


def _patch(monkeypatch, rec: _Recorder) -> None:
    monkeypatch.setattr(job, "connection", _dummy_connection)
    monkeypatch.setattr(job, "HttpClient", _DummyClient)
    monkeypatch.setattr(job, "select_stock_ids", lambda conn: {"005930": 1, "000660": 2})
    monkeypatch.setattr(job, "fetch_recent_researches", rec.fetch_recent_researches)
    monkeypatch.setattr(job, "fetch_research", rec.fetch_research)
    monkeypatch.setattr(job, "select_existing_nids", rec.select_existing_nids)
    monkeypatch.setattr(job, "upsert_researches", rec.upsert_researches)
    monkeypatch.setattr(job, "select_latest_write_date", lambda conn: SINCE)
    monkeypatch.setattr(job, "today", lambda: TODAY)


def test_run_stops_at_since_and_skips_unknown_and_existing(monkeypatch):
    page0 = [
        _item(1),
        _item(2, ticker="999999"),
        _item(3),
        _item(4, write_date=SINCE - timedelta(days=1)),
        _item(5),
    ]
    rec = _Recorder([(page0, True), ([_item(6)], False)], existing={3})
    _patch(monkeypatch, rec)

    loaded = job.collect_reports(since=SINCE)

    assert loaded == 1
    assert rec.page_calls == [0]
    assert rec.detail_calls == [1]
    assert [r.nid for r in rec.upserted] == [1]
    assert rec.upserted[0].attach_url == "u.pdf"
    assert rec.upserted[0].body == "본문"


def test_run_default_since_is_yesterday_and_continues_while_has_next(monkeypatch):
    rec = _Recorder([([_item(1, write_date=SINCE)], True), ([_item(2)], False)], set())
    _patch(monkeypatch, rec)

    loaded = job.collect_reports()

    assert loaded == 2
    assert rec.page_calls == [0, 1]


def test_run_stops_at_max_pages(monkeypatch):
    rec = _Recorder([([_item(1)], True)], set())
    _patch(monkeypatch, rec)

    job.collect_reports(since=SINCE)

    assert len(rec.page_calls) == job.MAX_PAGES


def test_run_fails_when_the_feed_lacks_even_the_reports_we_have(monkeypatch):
    """since 는 가진 최신 작성일보다 앞이라 정상이면 그 리서치가 다시 나온다."""
    rec = _Recorder([([], False)], set())
    _patch(monkeypatch, rec)

    with pytest.raises(RuntimeError, match="피드가 비어"):
        job.collect_reports(since=SINCE)


def test_empty_feed_is_fine_on_an_empty_table(monkeypatch):
    rec = _Recorder([([], False)], set())
    _patch(monkeypatch, rec)
    monkeypatch.setattr(job, "select_latest_write_date", lambda conn: None)

    assert job.collect_reports(since=SINCE) == 0


def test_no_new_report_is_not_a_failure(monkeypatch):
    rec = _Recorder([([_item(1)], False)], existing={1})
    _patch(monkeypatch, rec)

    assert job.collect_reports(since=SINCE) == 0


def test_rows_are_loaded_oldest_first(monkeypatch):
    """오래된 것부터 적재해야 중간에 멈춰도 MAX(write_date) 가 남은 공백을 가리지 않는다."""
    d24, d23, d22 = TODAY, TODAY - timedelta(days=1), TODAY - timedelta(days=2)
    pages = [
        ([_item(5, write_date=d24), _item(4, write_date=d23)], True),
        ([_item(3, write_date=d23), _item(2, write_date=d22)], False),
    ]
    rec = _Recorder(pages, set())
    _patch(monkeypatch, rec)

    loaded = job.collect_reports(since=d22)

    assert loaded == 4
    assert [(r.write_date, r.nid) for r in rec.upserted] == [(d22, 2), (d23, 3), (d23, 4), (d24, 5)]


def test_blocked_in_detail_keeps_older_batches(monkeypatch):
    from pipelines.common.clients.http import Blocked

    days = [TODAY - timedelta(days=n) for n in range(5)]
    rec = _Recorder([([_item(10 - n, write_date=d) for n, d in enumerate(days)], False)], set())
    _patch(monkeypatch, rec)
    monkeypatch.setattr(job, "COMMIT_BATCH", 2)
    fetch = rec.fetch_research

    def blocked_on_third(client, nid):
        if len(rec.detail_calls) == 2:
            raise Blocked("429 /research")
        return fetch(client, nid)

    monkeypatch.setattr(job, "fetch_research", blocked_on_third)

    with pytest.raises(Blocked):
        job.collect_reports(since=days[-1])

    assert [r.nid for r in rec.upserted] == [6, 7]


def test_blocked_in_listing_loads_nothing(monkeypatch):
    from pipelines.common.clients.http import Blocked

    rec = _Recorder([([_item(1)], True)], set())
    _patch(monkeypatch, rec)

    def blocked_on_second_page(client, index):
        if index == 1:
            raise Blocked("429 /research")
        return rec.fetch_recent_researches(client, index)

    monkeypatch.setattr(job, "fetch_recent_researches", blocked_on_second_page)

    with pytest.raises(Blocked):
        job.collect_reports(since=SINCE)

    assert rec.upserted == [] and rec.detail_calls == []


def test_detail_failure_is_not_saved_so_the_next_run_fetches_it_again(monkeypatch):
    rec = _Recorder([([_item(n) for n in range(1, 21)], False)], set())
    rec.detail_errors = {7}
    _patch(monkeypatch, rec)

    assert job.collect_reports(since=SINCE) == 19

    assert 7 not in {r.nid for r in rec.upserted}
    assert all(r.attach_url == "u.pdf" for r in rec.upserted)

    rec.existing = {r.nid for r in rec.upserted}
    rec.detail_errors, rec.detail_calls = set(), []
    assert job.collect_reports(since=SINCE) == 1
    assert rec.detail_calls == [7]


def test_run_fails_after_loading_when_detail_failure_rate_is_exceeded(monkeypatch):
    from pipelines.common.failures import FailureRateExceeded

    rec = _Recorder([([_item(n) for n in range(1, 11)], False)], set())
    rec.detail_errors = {1, 2}
    _patch(monkeypatch, rec)

    with pytest.raises(FailureRateExceeded):
        job.collect_reports(since=SINCE)

    assert sorted(r.nid for r in rec.upserted) == list(range(3, 11))


def test_batch_whose_details_all_fail_writes_nothing(monkeypatch):
    from pipelines.common.failures import FailureRateExceeded

    rec = _Recorder([([_item(1), _item(2)], False)], set())
    rec.detail_errors = {1, 2}
    _patch(monkeypatch, rec)

    with pytest.raises(FailureRateExceeded):
        job.collect_reports(since=SINCE)

    assert rec.upserted == []


def test_incremental_since(monkeypatch):
    monkeypatch.setattr(job, "connection", _dummy_connection)
    monkeypatch.setattr(job, "today", lambda: TODAY)
    cases = [
        (TODAY, SINCE),
        (TODAY - timedelta(days=14), TODAY - timedelta(days=15)),
        (None, SINCE),
    ]
    for latest, expected in cases:
        monkeypatch.setattr(job, "select_latest_write_date", lambda conn, latest=latest: latest)
        assert job.incremental_since() == expected


def test_select_latest_write_date(db_conn):
    from pipelines.researches.repositories.researches import (
        select_latest_write_date,
        upsert_researches,
    )
    from pipelines.researches.transformers.researches import parse_research, with_body
    from pipelines.stocks.models import MasterStock
    from pipelines.stocks.repositories.stocks import select_stock_ids, upsert_stocks

    upsert_stocks(db_conn, [MasterStock("TST001", "KRTST0000001", "테스트1", "KOSPI")])
    ids = select_stock_ids(db_conn, ["TST001"])
    rows = [
        parse_research(_item(990000001, ticker="TST001", write_date=date(2099, 1, 2))),
        parse_research(_item(990000002, ticker="TST001", write_date=date(2099, 1, 1))),
    ]
    upsert_researches(db_conn, ids, with_body(rows))

    assert select_latest_write_date(db_conn) == date(2099, 1, 2)
