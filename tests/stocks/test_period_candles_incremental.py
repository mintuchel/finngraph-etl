"""종목 기간봉 증분 시작점. DB 테스트는 2099년 날짜를 써서 실데이터보다 항상 최신이 되게 한다."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

import pipelines.stocks.jobs.compute_period_candles as period_job
from pipelines.stocks.models import DailyCandle, MasterStock
from pipelines.stocks.repositories.stock_candles_daily import upsert_daily_candles
from pipelines.stocks.repositories.stock_candles_period import (
    select_latest_base_dates,
    select_stocks_behind_daily,
)
from pipelines.stocks.repositories.stocks import select_stock_ids, upsert_stocks


class _DummyConn:
    def __enter__(self):
        return None

    def __exit__(self, *exc_info):
        return False


def test_select_latest_base_dates(db_conn):
    upsert_stocks(db_conn, [MasterStock("TST001", "KRTST0000001", "테스트1", "KOSPI")])
    stock_id = select_stock_ids(db_conn, ["TST001"])["TST001"]
    for period, base_date in [("W", "2099-12-14"), ("W", "2099-12-21"), ("M", "2099-12-01")]:
        db_conn.execute(
            "INSERT INTO stock_candles_period"
            " (stock_id, period, base_date, open, high, low, close, trade_volume)"
            " VALUES (%s, %s, %s, 1, 1, 1, 1, 1)",
            (stock_id, period, base_date),
        )

    assert select_latest_base_dates(db_conn) == {"W": date(2099, 12, 21), "M": date(2099, 12, 1)}


@pytest.mark.parametrize(
    "latest, expected",
    [
        ({"W": date(2026, 12, 21), "M": date(2026, 12, 1)}, date(2026, 11, 24)),
        ({"W": date(2026, 12, 21), "M": date(2026, 12, 21)}, date(2026, 12, 14)),
        ({"W": date(2026, 12, 21)}, None),
        ({}, None),
    ],
)
def test_incremental_start(monkeypatch, latest, expected):
    monkeypatch.setattr(period_job, "connection", lambda: _DummyConn())
    monkeypatch.setattr(period_job, "select_latest_base_dates", lambda conn, exchanges: latest)

    assert period_job.incremental_start() == expected


def _stock_with_daily(db_conn, day: date) -> int:
    upsert_stocks(db_conn, [MasterStock("TST001", "KRTST0000001", "테스트1", "KOSPI")])
    ids = select_stock_ids(db_conn, ["TST001"])
    one = Decimal("1")
    upsert_daily_candles(db_conn, ids, [DailyCandle("TST001", day, one, one, one, one, 1)])
    return ids["TST001"]


def test_stock_is_behind_until_period_candles_reach_first_daily(db_conn):
    first = date(2001, 1, 31)
    stock_id = _stock_with_daily(db_conn, first)
    assert select_stocks_behind_daily(db_conn)[stock_id] == first

    for period, base_date in [("W", "2001-02-05"), ("M", "2001-02-01")]:
        db_conn.execute(
            "INSERT INTO stock_candles_period"
            " (stock_id, period, base_date, open, high, low, close, trade_volume)"
            " VALUES (%s, %s, %s, 1, 1, 1, 1, 1)",
            (stock_id, period, base_date),
        )
    assert stock_id in select_stocks_behind_daily(db_conn)

    period_job._compute(db_conn, first, [stock_id])
    assert stock_id not in select_stocks_behind_daily(db_conn)


@pytest.fixture
def computed(monkeypatch) -> list[tuple]:
    calls: list[tuple] = []
    monkeypatch.setattr(period_job, "connection", lambda: _DummyConn())
    monkeypatch.setattr(period_job, "_compute", lambda conn, start, ids: calls.append((start, ids)))
    return calls


def test_backfill_computes_from_the_earliest_behind_stock(monkeypatch, computed):
    behind = {1: date(2025, 3, 4), 2: date(2024, 12, 26)}
    monkeypatch.setattr(period_job, "select_stocks_behind_daily", lambda conn, exchanges: behind)

    assert period_job.backfill_period_candles() == 2
    assert computed == [(date(2024, 12, 26), [1, 2])]


def test_backfill_does_nothing_when_no_stock_is_behind(monkeypatch, computed):
    monkeypatch.setattr(period_job, "select_stocks_behind_daily", lambda conn, exchanges: {})

    assert period_job.backfill_period_candles() == 0
    assert computed == []


def test_backfill_refetch_recomputes_given_tickers(monkeypatch, computed):
    monkeypatch.setattr(
        period_job, "select_stock_ids_by_exchange", lambda conn, exchanges, tickers: [7]
    )

    assert period_job.backfill_period_candles(["005930"]) == 1
    assert [ids for _, ids in computed] == [[7]]
