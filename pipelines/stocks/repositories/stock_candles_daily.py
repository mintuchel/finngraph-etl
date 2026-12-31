from __future__ import annotations

from datetime import date

import psycopg

from pipelines.stocks.models import DailyCandle

UPSERT_DAILY_SQL = """
INSERT INTO stock_candles_daily
       (stock_id, trade_date, open, high, low, close, trade_volume, trade_value)
VALUES (%(stock_id)s, %(trade_date)s, %(open)s, %(high)s, %(low)s, %(close)s, %(trade_volume)s,
        %(trade_value)s)
ON CONFLICT (stock_id, trade_date) DO UPDATE
   SET open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low,
       close = EXCLUDED.close, trade_volume = EXCLUDED.trade_volume,
       trade_value = COALESCE(EXCLUDED.trade_value, stock_candles_daily.trade_value)
"""


def upsert_daily_candles(
    conn: psycopg.Connection, stock_ids: dict[str, int], candles: list[DailyCandle]
) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            UPSERT_DAILY_SQL,
            [
                {
                    "stock_id": stock_ids[c.ticker],
                    "trade_date": c.trade_date,
                    "open": c.open,
                    "high": c.high,
                    "low": c.low,
                    "close": c.close,
                    "trade_volume": c.trade_volume,
                    "trade_value": c.trade_value,
                }
                for c in candles
            ],
        )


SELECT_TRADING_DAYS_SQL = """
SELECT DISTINCT d.trade_date
  FROM stock_candles_daily AS d
  JOIN stocks AS s ON s.id = d.stock_id
 WHERE d.trade_date BETWEEN %(start)s AND %(end)s
   AND s.exchange IN ('KOSPI', 'KOSDAQ')
 ORDER BY d.trade_date
"""

SELECT_FIRST_TRADE_DATE_SQL = """
SELECT min(d.trade_date)
  FROM stock_candles_daily AS d
  JOIN stocks AS s ON s.id = d.stock_id
 WHERE s.exchange IN ('KOSPI', 'KOSDAQ')
"""


def select_trading_days(conn: psycopg.Connection, start: date, end: date) -> list[date]:
    """국내 거래일. 미국 일봉의 날짜는 섞지 않는다."""
    rows = conn.execute(SELECT_TRADING_DAYS_SQL, {"start": start, "end": end}).fetchall()
    return [day for (day,) in rows]


def select_first_trade_date(conn: psycopg.Connection) -> date | None:
    """국내 일봉의 첫 거래일."""
    return conn.execute(SELECT_FIRST_TRADE_DATE_SQL).fetchone()[0]


SELECT_EARLIEST_TRADE_DATES_SQL = """
SELECT stock_id, min(trade_date) FROM stock_candles_daily
 WHERE stock_id = ANY(%(stock_ids)s)
 GROUP BY stock_id
"""


def select_earliest_trade_dates(conn: psycopg.Connection, stock_ids: list[int]) -> dict[int, date]:
    """종목별 가장 오래된 일봉 거래일. 일봉이 없는 종목은 키가 없다."""
    return dict(conn.execute(SELECT_EARLIEST_TRADE_DATES_SQL, {"stock_ids": stock_ids}).fetchall())
