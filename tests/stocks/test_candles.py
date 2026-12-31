from __future__ import annotations

from datetime import date
from decimal import Decimal
from pathlib import Path

from pipelines.stocks.models import DailyCandle, MasterStock
from pipelines.stocks.repositories.stock_candles_daily import (
    select_first_trade_date,
    select_trading_days,
    upsert_daily_candles,
)
from pipelines.stocks.repositories.stock_candles_period import compute_period_candles
from pipelines.stocks.repositories.stocks import select_stock_ids, upsert_stocks
from pipelines.stocks.transformers.candles import (
    default_start,
    floor_period_start,
    parse_sise,
    parse_trading_days,
)

FIXTURE = Path(__file__).parents[1] / "fixtures" / "naver" / "sise_005930.txt"
TEST_STOCK = MasterStock("TST001", "KRTST0000001", "테스트종목", "KOSPI")


def test_parse_sise_rows():
    candles = parse_sise(FIXTURE.read_text(), "005930")

    assert candles[0] == DailyCandle(
        ticker="005930",
        trade_date=date(2026, 9, 28),
        open=Decimal("284500"),
        high=Decimal("285500"),
        low=Decimal("268500"),
        close=Decimal("270000"),
        trade_volume=21346064,
    )
    assert [c.trade_date for c in candles] == [
        date(2026, 9, 28),
        date(2026, 9, 29),
        date(2026, 9, 30),
    ]


def test_parse_sise_handles_index_decimals_and_empty():
    text = """[['날짜','시가','고가','저가','종가','거래량','외국인소진율'],
["20260921", 6938.34, 7027.58, 6938.34, 7007.72, 246095, 0.0]]"""
    assert parse_trading_days(text) == [date(2026, 9, 21)]
    assert parse_sise("[['날짜']]", "005930") == []


def test_default_start_is_two_years_back():
    assert default_start(date(2026, 10, 1)) == date(2024, 10, 1)
    assert default_start(date(2028, 2, 29)) == date(2026, 2, 28)


def test_upsert_daily_candles_is_idempotent(db_conn):
    upsert_stocks(db_conn, [TEST_STOCK])
    ids = select_stock_ids(db_conn, ["TST001"])
    candles = parse_sise(FIXTURE.read_text(), "TST001")

    upsert_daily_candles(db_conn, ids, candles)
    upsert_daily_candles(db_conn, ids, candles)

    count = db_conn.execute(
        "SELECT count(*) FROM stock_candles_daily WHERE stock_id = %s", (ids["TST001"],)
    ).fetchone()[0]
    assert count == 3


def _candle(
    day: date, o: int, h: int, low: int, c: int, v: int, value: int | None = None
) -> DailyCandle:
    return DailyCandle("TST001", day, Decimal(o), Decimal(h), Decimal(low), Decimal(c), v, value)


def test_floor_period_start():
    assert floor_period_start(date(2026, 9, 30), "W") == date(2026, 9, 28)
    assert floor_period_start(date(2026, 9, 30), "M") == date(2026, 9, 1)


def test_compute_period_candles_aggregates_week_and_month(db_conn):
    upsert_stocks(db_conn, [TEST_STOCK])
    ids = select_stock_ids(db_conn, ["TST001"])
    upsert_daily_candles(
        db_conn,
        ids,
        [
            _candle(date(2026, 9, 28), 100, 120, 90, 110, 10),
            _candle(date(2026, 9, 29), 110, 130, 100, 105, 20, 200),
            _candle(date(2026, 9, 30), 105, 125, 80, 115, 30, 300),
            _candle(date(2026, 10, 1), 115, 140, 110, 135, 40),
        ],
    )

    for period in ("W", "M"):
        compute_period_candles(
            db_conn, period, floor_period_start(date(2026, 9, 30), period), [ids["TST001"]]
        )

    rows = db_conn.execute(
        """SELECT period, base_date, open, high, low, close, trade_volume, trade_value
             FROM stock_candles_period WHERE stock_id = %s ORDER BY period, base_date""",
        (ids["TST001"],),
    ).fetchall()
    assert rows == [
        ("M", date(2026, 9, 1), 100, 130, 80, 115, 60, 500),
        ("M", date(2026, 10, 1), 115, 140, 110, 135, 40, None),
        ("W", date(2026, 9, 28), 100, 140, 80, 135, 100, 500),
    ]


def test_trading_days_window_and_first_trade_date(db_conn):
    upsert_stocks(db_conn, [TEST_STOCK])
    ids = select_stock_ids(db_conn, ["TST001"])
    days = [date(2001, 1, 29), date(2001, 1, 30), date(2001, 1, 31)]
    upsert_daily_candles(
        db_conn,
        ids,
        [DailyCandle("TST001", d, Decimal(1), Decimal(1), Decimal(1), Decimal(1), 1) for d in days],
    )

    assert select_trading_days(db_conn, days[0], days[1]) == days[:2]
    assert select_first_trade_date(db_conn) == days[0]
