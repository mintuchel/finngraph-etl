"""수집 잡이 실제 stocks·researches 테이블에서 국내(KOSPI·KOSDAQ) 종목의 리서치만 남기는지 본다."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date

import pipelines.researches.jobs.collect_reports as job

TODAY = date(2026, 11, 20)

KOSPI_NID, KOSDAQ_NID, US_NID, UNKNOWN_NID = -101, -102, -103, -104


def _insert_stock(conn, ticker: str, exchange: str) -> int:
    return conn.execute(
        "INSERT INTO stocks (name, ticker, exchange) VALUES (%s, %s, %s) RETURNING id",
        (f"테스트{ticker}", ticker, exchange),
    ).fetchone()[0]


def _item(nid: int, ticker: str) -> dict:
    return {
        "nid": str(nid),
        "itemCode": ticker,
        "brokerCode": "61",
        "brokerName": "iM증권",
        "title": f"리서치 {nid}",
        "content": "<p>첫 문단</p><p>둘째 문단</p>",
        "writeDate": TODAY.isoformat(),
        "readCount": "10",
        "goalPrice": "370000",
        "opinionText": "Buy",
        "opinionType": "buy",
    }


class _DummyClient:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return None


def test_run_loads_only_kospi_and_kosdaq_stocks(db_conn, monkeypatch):
    _insert_stock(db_conn, "RSCKS1", "KOSPI")
    _insert_stock(db_conn, "RSCKQ1", "KOSDAQ")
    _insert_stock(db_conn, "RSCUS", "NASDAQ")
    feed = [
        _item(KOSPI_NID, "RSCKS1"),
        _item(KOSDAQ_NID, "RSCKQ1"),
        _item(US_NID, "RSCUS"),
        _item(UNKNOWN_NID, "RSC999"),
    ]

    @contextmanager
    def _shared_connection():
        yield db_conn

    monkeypatch.setattr(job, "connection", _shared_connection)
    monkeypatch.setattr(job, "HttpClient", _DummyClient)
    monkeypatch.setattr(job, "fetch_recent_researches", lambda client, index: (feed, False))
    monkeypatch.setattr(
        job,
        "fetch_research",
        lambda client, nid: {**_item(nid, "x"), "attachUrl": f"https://pdf.test/{nid}.pdf"},
    )
    monkeypatch.setattr(job, "today", lambda: TODAY)

    loaded = job.collect_reports()

    rows = db_conn.execute(
        """
        SELECT r.nid, s.exchange, r.body, r.attach_url
          FROM researches AS r JOIN stocks AS s ON s.id = r.stock_id
         WHERE r.nid = ANY(%s)
         ORDER BY r.nid DESC
        """,
        ([KOSPI_NID, KOSDAQ_NID, US_NID, UNKNOWN_NID],),
    ).fetchall()
    assert loaded == 2
    assert [(nid, exchange) for nid, exchange, _, _ in rows] == [
        (KOSPI_NID, "KOSPI"),
        (KOSDAQ_NID, "KOSDAQ"),
    ]
    assert rows[0][2] == "첫 문단\n\n둘째 문단"
    assert rows[0][3] == f"https://pdf.test/{KOSPI_NID}.pdf"
