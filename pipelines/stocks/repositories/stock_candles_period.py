from __future__ import annotations

from collections.abc import Sequence
from datetime import date

import psycopg

from pipelines.stocks.models import DOMESTIC_EXCHANGES

COMPUTE_PERIOD_SQL = """
WITH d AS (
  SELECT stock_id, trade_date, open, high, low, close, trade_volume, trade_value,
         date_trunc(%(unit)s, trade_date)::date AS base_date
    FROM stock_candles_daily
   WHERE trade_date >= %(since)s
     AND (%(stock_ids)s::bigint[] IS NULL OR stock_id = ANY(%(stock_ids)s))
)
INSERT INTO stock_candles_period
       (stock_id, period, base_date, open, high, low, close, trade_volume, trade_value)
SELECT stock_id, %(period)s, base_date,
       (array_agg(open  ORDER BY trade_date))[1],
       max(high), min(low),
       (array_agg(close ORDER BY trade_date DESC))[1],
       sum(trade_volume), sum(trade_value)
  FROM d
 GROUP BY stock_id, base_date
ON CONFLICT (stock_id, period, base_date) DO UPDATE
   SET open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low,
       close = EXCLUDED.close, trade_volume = EXCLUDED.trade_volume,
       trade_value = EXCLUDED.trade_value
"""

_UNITS = {"W": "week", "M": "month"}


def compute_period_candles(
    conn: psycopg.Connection, period: str, since: date, stock_ids: list[int] | None
) -> None:
    """since는 호출자가 floor_period_start로 내림해서 넘긴다. 아니면 경계 봉이 잘린다."""
    conn.execute(
        COMPUTE_PERIOD_SQL,
        {"unit": _UNITS[period], "period": period, "since": since, "stock_ids": stock_ids},
    )


SELECT_STOCKS_BEHIND_DAILY_SQL = """
SELECT d.stock_id, d.first_date
  FROM (SELECT stock_id, min(trade_date) AS first_date
          FROM stock_candles_daily GROUP BY stock_id) AS d
  JOIN stocks AS s ON s.id = d.stock_id AND s.exchange = ANY(%(exchanges)s)
  LEFT JOIN (SELECT stock_id,
                    min(base_date) FILTER (WHERE period = 'W') AS first_week,
                    min(base_date) FILTER (WHERE period = 'M') AS first_month
               FROM stock_candles_period GROUP BY stock_id) AS p USING (stock_id)
 WHERE p.first_week IS NULL OR p.first_week > date_trunc('week', d.first_date)::date
    OR p.first_month IS NULL OR p.first_month > date_trunc('month', d.first_date)::date
"""


def select_stocks_behind_daily(
    conn: psycopg.Connection, exchanges: Sequence[str] = DOMESTIC_EXCHANGES
) -> dict[int, date]:
    """그 시장에서 기간봉이 일봉의 시작까지 닿지 않는 종목의 stock_id → 가장 오래된 일봉."""
    params = {"exchanges": list(exchanges)}
    return dict(conn.execute(SELECT_STOCKS_BEHIND_DAILY_SQL, params).fetchall())


SELECT_LATEST_BASE_DATES_SQL = """
SELECT p.period, max(p.base_date)
  FROM stock_candles_period AS p
  JOIN stocks AS s ON s.id = p.stock_id
 WHERE s.exchange = ANY(%(exchanges)s)
 GROUP BY p.period
"""


def select_latest_base_dates(
    conn: psycopg.Connection, exchanges: Sequence[str] = DOMESTIC_EXCHANGES
) -> dict[str, date]:
    """그 시장의 period(W·M)별 가장 최신 base_date. 행이 없는 period 는 키가 없다."""
    params = {"exchanges": list(exchanges)}
    return dict(conn.execute(SELECT_LATEST_BASE_DATES_SQL, params).fetchall())
