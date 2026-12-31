"""stocks.change_rate_1w/1m/3m 스냅샷. 2001년 날짜를 써서 실데이터와 섞이지 않게 한다."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

import pipelines.stocks.jobs.compute_returns as job
from pipelines.stocks.models import DailyCandle, MasterStock
from pipelines.stocks.repositories.stock_candles_daily import upsert_daily_candles
from pipelines.stocks.repositories.stocks import (
    select_stock_ids,
    update_period_change_rates,
    upsert_stocks,
)

LATEST = date(2001, 6, 1)


def _candle(ticker: str, day: date, close: str) -> DailyCandle:
    c = Decimal(close)
    return DailyCandle(ticker, day, c, c, c, c, 10)


def _row(conn, ticker: str):
    return conn.execute(
        "SELECT change_rate_1w, change_rate_1m, change_rate_3m, change_rate_base_date"
        " FROM stocks WHERE ticker = %s",
        (ticker,),
    ).fetchone()


def test_compute_returns_uses_previous_trading_day_and_nulls_when_missing(db_conn):
    upsert_stocks(db_conn, [MasterStock("TRT001", "KRTRT0000001", "수익률1", "KOSPI")])
    ids = select_stock_ids(db_conn, ["TRT001"])
    upsert_daily_candles(
        db_conn,
        ids,
        [
            _candle("TRT001", LATEST - timedelta(days=8), "100"),
            _candle("TRT001", LATEST, "110"),
        ],
    )

    changed = update_period_change_rates(db_conn, ["TRT001"])

    assert changed == 1
    assert _row(db_conn, "TRT001") == (Decimal("10.0000"), None, None, LATEST)
    assert update_period_change_rates(db_conn, ["TRT001"]) == 0


def test_compute_returns_handles_zero_close_and_all_three_windows(db_conn):
    upsert_stocks(db_conn, [MasterStock("TRT002", "KRTRT0000002", "수익률2", "KOSPI")])
    ids = select_stock_ids(db_conn, ["TRT002"])
    upsert_daily_candles(
        db_conn,
        ids,
        [
            _candle("TRT002", LATEST - timedelta(days=90), "0"),
            _candle("TRT002", LATEST - timedelta(days=30), "200"),
            _candle("TRT002", LATEST - timedelta(days=7), "250"),
            _candle("TRT002", LATEST, "300"),
        ],
    )

    update_period_change_rates(db_conn, ["TRT002"])

    assert _row(db_conn, "TRT002") == (Decimal("20.0000"), Decimal("50.0000"), None, LATEST)


def test_job_runs_over_all_stocks_when_tickers_is_none(db_conn, monkeypatch):
    from contextlib import contextmanager

    @contextmanager
    def same():
        yield db_conn

    monkeypatch.setattr(job, "connection", same)
    upsert_stocks(db_conn, [MasterStock("TRT003", "KRTRT0000003", "수익률3", "KOSPI")])
    ids = select_stock_ids(db_conn, ["TRT003"])
    upsert_daily_candles(
        db_conn,
        ids,
        [_candle("TRT003", LATEST - timedelta(days=7), "100"), _candle("TRT003", LATEST, "90")],
    )

    assert job.compute_returns() >= 1
    assert _row(db_conn, "TRT003")[0] == Decimal("-10.0000")
