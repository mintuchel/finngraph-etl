"""theme_candles_daily 조회·적재.

지수 규칙은 transformers/candles.py에 있고 여기는 테이블만 안다. 구성 종목 조회는
theme_stocks ⋈ stocks ⋈ stock_candles_daily를 그대로 돌려주고, 참여 여부 판정(상장주식수,
전일 봉 유무)은 transformer가 한다 — 규칙이 한 곳에만 있게 하려는 것이다.
"""

from __future__ import annotations

from dataclasses import asdict
from datetime import date
from decimal import Decimal

import psycopg

from pipelines.themes.models import ConstituentCandle, ThemeCandle

SELECT_ANCHORS_SQL = """
SELECT DISTINCT ON (theme_id) theme_id, close
  FROM theme_candles_daily
 WHERE theme_id = ANY(%(theme_ids)s) AND trade_date < %(before)s
 ORDER BY theme_id, trade_date DESC
"""

SELECT_CONSTITUENT_CANDLES_SQL = """
SELECT c.stock_id, c.trade_date, c.open, c.high, c.low, c.close, c.trade_volume, s.listed_shares,
       c.trade_value
  FROM theme_stocks AS ts
  JOIN stocks AS s ON s.id = ts.stock_id
  JOIN stock_candles_daily AS c ON c.stock_id = ts.stock_id
 WHERE ts.theme_id = %(theme_id)s
   AND c.trade_date BETWEEN %(since)s AND %(end)s
   AND c.open IS NOT NULL AND c.high IS NOT NULL AND c.low IS NOT NULL
   AND c.close IS NOT NULL AND c.trade_volume IS NOT NULL
 ORDER BY c.trade_date, c.stock_id
"""

UPSERT_THEME_DAILY_SQL = """
INSERT INTO theme_candles_daily
       (theme_id, trade_date, open, high, low, close, trade_volume, trade_value)
VALUES (%(theme_id)s, %(trade_date)s, %(open)s, %(high)s, %(low)s, %(close)s, %(trade_volume)s,
        %(trade_value)s)
ON CONFLICT (theme_id, trade_date) DO UPDATE
   SET open = EXCLUDED.open, high = EXCLUDED.high, low = EXCLUDED.low,
       close = EXCLUDED.close, trade_volume = EXCLUDED.trade_volume,
       trade_value = EXCLUDED.trade_value
"""

REFRESH_CHANGE_RATE_SQL = """
UPDATE theme_candles_daily AS c
   SET change_rate = r.change_rate
  FROM (
    SELECT d.theme_id, d.trade_date,
           ROUND((d.close / NULLIF(prev.close, 0) - 1) * 100, 2) AS change_rate
      FROM theme_candles_daily AS d
      LEFT JOIN LATERAL (
             SELECT p.close FROM theme_candles_daily AS p
              WHERE p.theme_id = d.theme_id AND p.trade_date < d.trade_date
              ORDER BY p.trade_date DESC LIMIT 1
           ) AS prev ON true
     WHERE d.trade_date >= %(since)s
       AND (%(theme_ids)s::bigint[] IS NULL OR d.theme_id = ANY(%(theme_ids)s))
  ) AS r
 WHERE c.theme_id = r.theme_id
   AND c.trade_date = r.trade_date
   AND c.change_rate IS DISTINCT FROM r.change_rate
"""


def select_anchors(
    conn: psycopg.Connection, theme_ids: list[int], before: date
) -> dict[int, Decimal]:
    """행이 없는 테마는 빠진다."""
    if not theme_ids:
        return {}
    rows = conn.execute(SELECT_ANCHORS_SQL, {"theme_ids": theme_ids, "before": before}).fetchall()
    return {theme_id: close for theme_id, close in rows}


def select_constituent_candles(
    conn: psycopg.Connection, theme_id: int, since: date, end: date
) -> list[ConstituentCandle]:
    """테마 구성 종목의 [since, end] 일봉. since는 보통 캘린더 첫 거래일(t-1로만 쓰는 날)이다."""
    rows = conn.execute(
        SELECT_CONSTITUENT_CANDLES_SQL, {"theme_id": theme_id, "since": since, "end": end}
    ).fetchall()
    return [ConstituentCandle(*row) for row in rows]


def upsert_theme_daily_candles(conn: psycopg.Connection, candles: list[ThemeCandle]) -> None:
    with conn.cursor() as cur:
        cur.executemany(UPSERT_THEME_DAILY_SQL, [asdict(c) for c in candles])


def refresh_change_rates(conn: psycopg.Connection, since: date, theme_ids: list[int] | None) -> int:
    """since 이후 일봉 등락률을 다시 계산한다. 값이 바뀐 행 수를 돌려준다."""
    return conn.execute(REFRESH_CHANGE_RATE_SQL, {"since": since, "theme_ids": theme_ids}).rowcount


SELECT_LATEST_TRADE_DATE_SQL = "SELECT max(trade_date) FROM theme_candles_daily"


def select_latest_trade_date(conn: psycopg.Connection) -> date | None:
    """테마 일봉 전체에서 가장 최신 거래일. 행이 없으면 None."""
    return conn.execute(SELECT_LATEST_TRADE_DATE_SQL).fetchone()[0]
