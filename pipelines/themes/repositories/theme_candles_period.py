from __future__ import annotations

from datetime import date

import psycopg

COMPUTE_PERIOD_SQL = """
WITH d AS (
  SELECT theme_id, trade_date, open, high, low, close, trade_volume, trade_value,
         date_trunc(%(unit)s, trade_date)::date AS base_date
    FROM theme_candles_daily
   WHERE trade_date >= %(since)s
     AND (%(theme_ids)s::bigint[] IS NULL OR theme_id = ANY(%(theme_ids)s))
)
INSERT INTO theme_candles_period
       (theme_id, period, base_date, open, high, low, close, trade_volume, trade_value)
SELECT theme_id, %(period)s, base_date,
       (array_agg(open  ORDER BY trade_date))[1],
       max(high), min(low),
       (array_agg(close ORDER BY trade_date DESC))[1],
       sum(trade_volume), sum(trade_value)
  FROM d
 GROUP BY theme_id, base_date
ON CONFLICT (theme_id, period, base_date) DO UPDATE
   SET open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low,
       close = EXCLUDED.close, trade_volume = EXCLUDED.trade_volume,
       trade_value = EXCLUDED.trade_value
"""

_UNITS = {"W": "week", "M": "month"}

REFRESH_CHANGE_RATE_SQL = """
UPDATE theme_candles_period AS c
   SET change_rate = r.change_rate
  FROM (
    SELECT d.theme_id, d.period, d.base_date,
           ROUND((d.close / NULLIF(prev.close, 0) - 1) * 100, 2) AS change_rate
      FROM theme_candles_period AS d
      LEFT JOIN LATERAL (
             SELECT p.close FROM theme_candles_period AS p
              WHERE p.theme_id = d.theme_id AND p.period = d.period
                AND p.base_date < d.base_date
              ORDER BY p.base_date DESC LIMIT 1
           ) AS prev ON true
     WHERE d.base_date >= date_trunc(
             CASE d.period WHEN 'W' THEN 'week' ELSE 'month' END, %(since)s::date
           )::date
       AND (%(theme_ids)s::bigint[] IS NULL OR d.theme_id = ANY(%(theme_ids)s))
  ) AS r
 WHERE c.theme_id = r.theme_id
   AND c.period = r.period
   AND c.base_date = r.base_date
   AND c.change_rate IS DISTINCT FROM r.change_rate
"""


def compute_period_candles(
    conn: psycopg.Connection, period: str, since: date, theme_ids: list[int] | None
) -> None:
    """since는 호출자가 floor_period_start로 내림해서 넘긴다. 아니면 경계 봉이 잘린다."""
    conn.execute(
        COMPUTE_PERIOD_SQL,
        {"unit": _UNITS[period], "period": period, "since": since, "theme_ids": theme_ids},
    )


def refresh_change_rates(conn: psycopg.Connection, since: date, theme_ids: list[int] | None) -> int:
    """since가 속한 주·월부터의 주·월봉 등락률을 다시 계산한다. 값이 바뀐 행 수를 돌려준다."""
    return conn.execute(REFRESH_CHANGE_RATE_SQL, {"since": since, "theme_ids": theme_ids}).rowcount


SELECT_LATEST_BASE_DATES_SQL = """
SELECT period, max(base_date) FROM theme_candles_period GROUP BY period
"""


def select_latest_base_dates(conn: psycopg.Connection) -> dict[str, date]:
    """period(W·M)별 가장 최신 base_date. 행이 없는 period 는 키가 없다."""
    return dict(conn.execute(SELECT_LATEST_BASE_DATES_SQL).fetchall())
