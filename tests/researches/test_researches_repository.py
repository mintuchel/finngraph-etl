"""researches repository 를 실제 DB 로 확인한다."""

from __future__ import annotations

from datetime import date

from pipelines.researches.models import Research
from pipelines.researches.repositories.researches import (
    select_stock_ids_with_reports,
    upsert_researches,
)


def _insert_research(conn, nid: int, title: str = "제목", body: str | None = "본문") -> int:
    stock_id = conn.execute(
        "INSERT INTO stocks (name, ticker, exchange) VALUES (%s, %s, 'KOSPI') RETURNING id",
        (f"테스트{nid}", f"E{abs(nid):05d}"),
    ).fetchone()[0]
    return conn.execute(
        """
        INSERT INTO researches
          (nid, stock_id, broker_code, broker_name, title, content, body, write_date)
        VALUES (%s, %s, '61', 'iM증권', %s, '<p>본문</p>', %s, '2026-11-20')
        RETURNING id
        """,
        (nid, stock_id, title, body),
    ).fetchone()[0]


def test_stock_ids_with_reports(db_conn):
    research_id = _insert_research(db_conn, -209)
    with_report = db_conn.execute(
        "SELECT stock_id FROM researches WHERE id = %s", (research_id,)
    ).fetchone()[0]
    without = db_conn.execute(
        "INSERT INTO stocks (name, ticker, exchange) VALUES ('무리서치', 'E00210', 'KOSPI')"
        " RETURNING id"
    ).fetchone()[0]

    found = select_stock_ids_with_reports(db_conn)

    assert with_report in found and without not in found


def _research(nid: int, ticker: str, title: str, body: str, read_count: int = 1) -> Research:
    return Research(
        nid=nid,
        ticker=ticker,
        broker_code="61",
        broker_name="iM증권",
        title=title,
        content=f"<p>{body}</p>",
        write_date=date(2026, 11, 20),
        read_count=read_count,
        body=body,
    )


def test_upsert_overwrites_the_existing_research(db_conn):
    research_id = _insert_research(db_conn, -206, title="제목", body="본문")
    stock_id = db_conn.execute(
        "SELECT stock_id FROM researches WHERE id = %s", (research_id,)
    ).fetchone()[0]

    upsert_researches(
        db_conn,
        {"E00206": stock_id},
        [_research(-206, "E00206", "바뀐 제목", "바뀐 본문", read_count=9)],
    )

    assert db_conn.execute(
        "SELECT id, title, body, read_count FROM researches WHERE nid = -206"
    ).fetchall() == [(research_id, "바뀐 제목", "바뀐 본문", 9)]
