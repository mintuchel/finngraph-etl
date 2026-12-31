"""테마 봉 repository·compute job DB 테스트.

2001년 날짜를 써서 실데이터와 캘린더가 섞이지 않게 한다.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

import pipelines.themes.jobs.compute_change_rates as change_rates_job
import pipelines.themes.jobs.compute_daily_candles as daily_job
import pipelines.themes.jobs.compute_period_candles as period_job
from pipelines.common.failures import FailureRateExceeded
from pipelines.stocks.models import DailyCandle, MasterStock
from pipelines.stocks.repositories.stock_candles_daily import upsert_daily_candles
from pipelines.stocks.repositories.stocks import select_stock_ids, upsert_stocks
from pipelines.themes.models import ThemeCandle
from pipelines.themes.repositories.theme_candles_daily import (
    select_anchors,
    select_constituent_candles,
    upsert_theme_daily_candles,
)

D = [
    date(2001, 1, 29),
    date(2001, 1, 30),
    date(2001, 1, 31),
    date(2001, 2, 1),
    date(2001, 2, 2),
    date(2001, 2, 5),
]
STOCKS = [
    MasterStock("TST001", "KRTST0000001", "테스트1", "KOSPI"),
    MasterStock("TST002", "KRTST0000002", "테스트2", "KOSPI"),
]


def _candle(ticker: str, day: date, close: str, trade_volume: int = 10) -> DailyCandle:
    c = Decimal(close)
    return DailyCandle(ticker, day, c, c, c, c, trade_volume)


def _setup(conn, shares=(1000, 500), theme_names=("테마A",)) -> tuple[dict[str, int], list[int]]:
    upsert_stocks(conn, STOCKS)
    ids = select_stock_ids(conn, ["TST001", "TST002"])
    for ticker, n in zip(("TST001", "TST002"), shares, strict=True):
        conn.execute("UPDATE stocks SET listed_shares = %s WHERE ticker = %s", (n, ticker))
    theme_ids = []
    for name in theme_names:
        theme_id = conn.execute(
            "INSERT INTO themes (name) VALUES (%s) RETURNING id", (name,)
        ).fetchone()[0]
        conn.execute(
            "INSERT INTO theme_stocks (theme_id, stock_id) VALUES (%s, %s), (%s, %s)",
            (theme_id, ids["TST001"], theme_id, ids["TST002"]),
        )
        theme_ids.append(theme_id)
    return ids, theme_ids


def _load_two_stocks(conn, ids, closes1, closes2) -> None:
    candles = [_candle("TST001", d, c) for d, c in zip(D, closes1, strict=False)]
    candles += [_candle("TST002", d, c) for d, c in zip(D, closes2, strict=False)]
    upsert_daily_candles(conn, ids, candles)


def _daily(conn, theme_id):
    return conn.execute(
        "SELECT trade_date, close, trade_volume, change_rate FROM theme_candles_daily"
        " WHERE theme_id = %s ORDER BY trade_date",
        (theme_id,),
    ).fetchall()


def test_constituent_candles_carry_listed_shares_and_skip_null_bars(db_conn):
    ids, [theme_id] = _setup(db_conn, shares=(1000, None))
    _load_two_stocks(db_conn, ids, ["100", "110"], ["200", "180"])
    db_conn.execute(
        "UPDATE stock_candles_daily SET close = NULL WHERE stock_id = %s AND trade_date = %s",
        (ids["TST002"], D[1]),
    )

    rows = select_constituent_candles(db_conn, theme_id, D[0], D[1])

    assert [(r.stock_id, r.trade_date, r.listed_shares) for r in rows] == [
        (ids["TST001"], D[0], 1000),
        (ids["TST002"], D[0], None),
        (ids["TST001"], D[1], 1000),
    ]
    assert isinstance(rows[0].close, Decimal)


def test_daily_upsert_is_idempotent_and_keeps_change_rate(db_conn):
    _, [theme_id] = _setup(db_conn)
    candle = ThemeCandle(
        theme_id, D[1], Decimal(1000), Decimal(1000), Decimal(1000), Decimal(1000), 5
    )

    upsert_theme_daily_candles(db_conn, [candle])
    db_conn.execute(
        "UPDATE theme_candles_daily SET change_rate = 1.5 WHERE theme_id = %s", (theme_id,)
    )
    upsert_theme_daily_candles(db_conn, [candle])

    assert _daily(db_conn, theme_id) == [(D[1], Decimal("1000.0000"), 5, Decimal("1.5000"))]
    assert select_anchors(db_conn, [theme_id], before=D[2]) == {theme_id: Decimal("1000.0000")}
    assert select_anchors(db_conn, [theme_id], before=D[1]) == {}


def test_compute_daily_candles_wires_sql_and_is_idempotent(db_conn, bind_connection):
    """값 자체는 test_candles.py가 검증한다. 여기선 조회·적재 연결과 재실행 멱등성만 본다."""
    ids, [theme_id] = _setup(db_conn)
    _load_two_stocks(db_conn, ids, ["100", "110", "110"], ["200", "180", "216"])
    bind_connection(daily_job)

    first = daily_job.compute_daily_candles(start=D[0], end=D[2], theme_ids=[theme_id])
    again = daily_job.compute_daily_candles(start=D[0], end=D[2], theme_ids=[theme_id])

    assert first == again == 2
    assert [(r[0], r[1], r[2]) for r in _daily(db_conn, theme_id)] == [
        (D[1], Decimal("1000.0000"), 20),
        (D[2], Decimal("1100.0000"), 20),
    ]


def test_compute_daily_candles_chains_through_anchor_across_windows(db_conn, bind_connection):
    ids, [theme_id] = _setup(db_conn)
    _load_two_stocks(db_conn, ids, ["100", "110", "110", "121"], ["200", "180", "216", "216"])
    bind_connection(daily_job)

    daily_job.compute_daily_candles(start=D[0], end=D[2], theme_ids=[theme_id])
    daily_job.compute_daily_candles(start=D[2], end=D[3], theme_ids=[theme_id])

    assert _daily(db_conn, theme_id)[-1][:2] == (D[3], Decimal("1155.0000"))


def test_compute_daily_candles_isolates_theme_failures(db_conn, bind_connection, monkeypatch):
    ids, [ok_id, bad_id] = _setup(db_conn, theme_names=("테마A", "테마B"))
    _load_two_stocks(db_conn, ids, ["100", "110"], ["200", "180"])
    bind_connection(daily_job)
    real = daily_job.compute_theme_candles

    def flaky(theme_id, *args, **kwargs):
        if theme_id == bad_id:
            raise RuntimeError("boom")
        return real(theme_id, *args, **kwargs)

    monkeypatch.setattr(daily_job, "compute_theme_candles", flaky)

    with pytest.raises(FailureRateExceeded):
        daily_job.compute_daily_candles(start=D[0], end=D[1], theme_ids=[ok_id, bad_id])

    assert len(_daily(db_conn, ok_id)) == 1
    assert _daily(db_conn, bad_id) == []


def test_period_and_change_rates_across_week_and_month_boundary(db_conn, bind_connection):
    ids, [theme_id] = _setup(db_conn)
    closes = ["100", "110", "121", "133.1", "146.41", "161.051"]
    _load_two_stocks(db_conn, ids, closes, closes)
    bind_connection(daily_job, period_job, change_rates_job)

    daily_job.compute_daily_candles(start=D[0], end=D[5], theme_ids=[theme_id])
    period_job.compute_period_candles(start=D[0], theme_ids=[theme_id])
    period_job.compute_period_candles(start=D[0], theme_ids=[theme_id])
    changed = change_rates_job.compute_change_rates(start=D[0], theme_ids=[theme_id])

    periods = db_conn.execute(
        "SELECT period, base_date, open, close, trade_volume, trade_value, change_rate"
        " FROM theme_candles_period WHERE theme_id = %s ORDER BY period, base_date",
        (theme_id,),
    ).fetchall()
    D1100, D1610 = Decimal("1100.0000"), Decimal("1610.5100")
    assert periods == [
        ("M", date(2001, 1, 1), D1100, Decimal("1210.0000"), 40, None, None),
        ("M", date(2001, 2, 1), Decimal("1331.0000"), D1610, 60, None, Decimal("33.1000")),
        ("W", date(2001, 1, 29), D1100, Decimal("1464.1000"), 80, None, None),
        ("W", date(2001, 2, 5), D1610, D1610, 20, None, Decimal("10.0000")),
    ]
    daily = _daily(db_conn, theme_id)
    assert daily[0][3] is None
    assert [r[3] for r in daily[1:]] == [Decimal("10.0000")] * 4
    assert changed == 4 + 2
    assert change_rates_job.compute_change_rates(start=D[0], theme_ids=[theme_id]) == 0


def test_count_constituents_counts_listed_shares(db_conn, bind_connection):
    from pipelines.themes.repositories.theme_stocks import count_constituents

    _, [theme_id] = _setup(db_conn)
    total, with_shares = count_constituents(db_conn, [theme_id])
    assert total > 0 and with_shares == total

    db_conn.execute("UPDATE stocks SET listed_shares = NULL")
    assert count_constituents(db_conn, [theme_id]) == (total, 0)
    assert count_constituents(db_conn, None)[0] >= total


def test_stock_upsert_keeps_trade_value_when_backfill_rewrites_without_it(db_conn):
    ids, _ = _setup(db_conn)
    detail = DailyCandle("TST001", D[0], *([Decimal("100")] * 4), 10, trade_value=4200)
    backfill = DailyCandle("TST001", D[0], *([Decimal("101")] * 4), 11)

    upsert_daily_candles(db_conn, ids, [detail])
    upsert_daily_candles(db_conn, ids, [backfill])

    close, trade_volume, trade_value = db_conn.execute(
        "SELECT close, trade_volume, trade_value FROM stock_candles_daily"
        " WHERE stock_id = %s AND trade_date = %s",
        (ids["TST001"], D[0]),
    ).fetchone()
    assert (close, trade_volume, trade_value) == (Decimal("101.0000"), 11, 4200)

    upsert_daily_candles(
        db_conn, ids, [DailyCandle("TST001", D[0], *([Decimal("102")] * 4), 12, 4300)]
    )
    assert (
        db_conn.execute(
            "SELECT trade_value FROM stock_candles_daily WHERE stock_id = %s AND trade_date = %s",
            (ids["TST001"], D[0]),
        ).fetchone()[0]
        == 4300
    )


def test_compute_daily_candles_sums_constituent_trade_values(db_conn, bind_connection):
    ids, [theme_id] = _setup(db_conn)
    candles = []
    for ticker, closes, values in (
        ("TST001", ("100", "110", "120"), (None, 300, None)),
        ("TST002", ("200", "180", "216"), (None, 700, None)),
    ):
        for day, close, value in zip(D, closes, values, strict=False):
            c = Decimal(close)
            candles.append(DailyCandle(ticker, day, c, c, c, c, 10, value))
    upsert_daily_candles(db_conn, ids, candles)
    bind_connection(daily_job, period_job)

    daily_job.compute_daily_candles(start=D[0], end=D[2], theme_ids=[theme_id])

    rows = db_conn.execute(
        "SELECT trade_date, trade_value FROM theme_candles_daily WHERE theme_id = %s ORDER BY trade_date",
        (theme_id,),
    ).fetchall()
    assert rows == [(D[1], 1000), (D[2], None)]

    period_job.compute_period_candles(start=D[0], theme_ids=[theme_id])
    assert db_conn.execute(
        "SELECT trade_volume, trade_value FROM theme_candles_period"
        " WHERE theme_id = %s AND period = 'W' AND base_date = %s",
        (theme_id, D[0]),
    ).fetchone() == (40, 1000)
