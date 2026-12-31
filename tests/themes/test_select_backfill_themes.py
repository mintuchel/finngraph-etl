"""테마 봉 백필 대상. DB 테스트는 2001년 날짜를 써서 실데이터와 섞이지 않게 한다."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pipelines.themes.jobs.select_backfill_themes as job
from pipelines.stocks.models import DailyCandle, MasterStock
from pipelines.stocks.repositories.stock_candles_daily import upsert_daily_candles
from pipelines.stocks.repositories.stocks import select_stock_ids, upsert_stocks
from pipelines.themes.repositories.theme_stocks import select_theme_ids_with_short_history


class _DummyConn:
    def __enter__(self):
        return None

    def __exit__(self, *exc_info):
        return False


def test_picks_short_history_or_all(monkeypatch):
    monkeypatch.setattr(job, "connection", lambda: _DummyConn())
    monkeypatch.setattr(job, "select_theme_ids", lambda conn: [1, 2, 3])
    monkeypatch.setattr(job, "select_theme_ids_with_short_history", lambda conn, max_lag: [2])

    assert job.select_backfill_themes() == [2]
    assert job.select_backfill_themes(all_themes=True) == [1, 2, 3]


def _theme(conn, name: str, stock_id: int) -> int:
    theme_id = conn.execute(
        "INSERT INTO themes (name) VALUES (%s) RETURNING id", (name,)
    ).fetchone()[0]
    conn.execute(
        "INSERT INTO theme_stocks (theme_id, stock_id) VALUES (%s, %s)", (theme_id, stock_id)
    )
    return theme_id


def _candles(conn, theme_id: int, day: str, week: str | None, month: str | None) -> None:
    conn.execute(
        "INSERT INTO theme_candles_daily (theme_id, trade_date, close) VALUES (%s, %s, 1)",
        (theme_id, day),
    )
    for period, base_date in (("W", week), ("M", month)):
        if base_date:
            conn.execute(
                "INSERT INTO theme_candles_period (theme_id, period, base_date, close)"
                " VALUES (%s, %s, %s, 1)",
                (theme_id, period, base_date),
            )


def test_select_theme_ids_with_short_history(db_conn):
    upsert_stocks(
        db_conn,
        [
            MasterStock("TST001", "KRTST0000001", "테스트1", "KOSPI"),
            MasterStock("TST002", "KRTST0000002", "테스트2", "KOSPI"),
        ],
    )
    ids = select_stock_ids(db_conn, ["TST001", "TST002"])
    db_conn.execute("UPDATE stocks SET listed_shares = 1000 WHERE id = %s", (ids["TST001"],))
    one = Decimal("1")
    upsert_daily_candles(
        db_conn,
        ids,
        [DailyCandle(t, date(2001, 1, 30), one, one, one, one, 1) for t in ("TST001", "TST002")],
    )

    full = _theme(db_conn, "다참", ids["TST001"])
    _candles(db_conn, full, "2001-01-31", "2001-01-29", "2001-01-01")
    empty = _theme(db_conn, "봉없음", ids["TST001"])
    recent = _theme(db_conn, "최근만", ids["TST001"])
    _candles(db_conn, recent, "2001-03-01", "2001-02-26", "2001-03-01")
    no_month = _theme(db_conn, "월봉없음", ids["TST001"])
    _candles(db_conn, no_month, "2001-01-31", "2001-01-29", None)
    no_shares = _theme(db_conn, "주식수없음", ids["TST002"])

    found = set(select_theme_ids_with_short_history(db_conn, 14))

    assert found & {full, empty, recent, no_month, no_shares} == {empty, recent, no_month}
