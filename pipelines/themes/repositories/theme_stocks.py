from __future__ import annotations

import psycopg

from pipelines.themes.models import ThemeStock

SELECT_THEME_IDS_SQL = """
SELECT DISTINCT theme_id FROM theme_stocks
 WHERE %(theme_ids)s::bigint[] IS NULL OR theme_id = ANY(%(theme_ids)s)
 ORDER BY theme_id
"""

UPSERT_THEME_STOCK_SQL = """
INSERT INTO theme_stocks (theme_id, stock_id, reason)
VALUES (%(theme_id)s, %(stock_id)s, %(reason)s)
ON CONFLICT (theme_id, stock_id) DO UPDATE SET reason = EXCLUDED.reason
 WHERE theme_stocks.reason IS NULL AND EXCLUDED.reason IS NOT NULL
"""


COUNT_CONSTITUENTS_SQL = """
SELECT count(DISTINCT ts.stock_id),
       count(DISTINCT ts.stock_id) FILTER (WHERE s.listed_shares > 0)
  FROM theme_stocks AS ts
  JOIN stocks AS s ON s.id = ts.stock_id
 WHERE %(theme_ids)s::bigint[] IS NULL OR ts.theme_id = ANY(%(theme_ids)s)
"""


def select_theme_ids(conn: psycopg.Connection, theme_ids: list[int] | None = None) -> list[int]:
    rows = conn.execute(SELECT_THEME_IDS_SQL, {"theme_ids": theme_ids}).fetchall()
    return [theme_id for (theme_id,) in rows]


def count_constituents(
    conn: psycopg.Connection, theme_ids: list[int] | None = None
) -> tuple[int, int]:
    """(구성 종목 수, 그중 상장주식수가 있는 종목 수)."""
    total, with_shares = conn.execute(COUNT_CONSTITUENTS_SQL, {"theme_ids": theme_ids}).fetchone()
    return total, with_shares


def upsert_theme_stocks(
    conn: psycopg.Connection, theme_id: int, stock_ids: dict[str, int], stocks: list[ThemeStock]
) -> None:
    """stocks에 없는 티커는 호출자가 미리 걸러 넘긴다."""
    with conn.cursor() as cur:
        cur.executemany(
            UPSERT_THEME_STOCK_SQL,
            [
                {"theme_id": theme_id, "stock_id": stock_ids[s.ticker], "reason": s.reason}
                for s in stocks
            ],
        )


SELECT_THEME_IDS_WITH_SHORT_HISTORY_SQL = """
WITH stock_first AS (
  SELECT stock_id, min(trade_date) AS first_date FROM stock_candles_daily GROUP BY stock_id
), expected AS (
  SELECT ts.theme_id, min(f.first_date) AS first_date
    FROM theme_stocks AS ts
    JOIN stocks AS s ON s.id = ts.stock_id AND s.listed_shares > 0
    JOIN stock_first AS f ON f.stock_id = ts.stock_id
   GROUP BY ts.theme_id
), daily AS (
  SELECT theme_id, min(trade_date) AS first_date FROM theme_candles_daily GROUP BY theme_id
), period AS (
  SELECT theme_id,
         min(base_date) FILTER (WHERE period = 'W') AS first_week,
         min(base_date) FILTER (WHERE period = 'M') AS first_month
    FROM theme_candles_period GROUP BY theme_id
)
SELECT e.theme_id
  FROM expected AS e
  LEFT JOIN daily AS d ON d.theme_id = e.theme_id
  LEFT JOIN period AS p ON p.theme_id = e.theme_id
 WHERE d.first_date IS NULL OR d.first_date > e.first_date + %(max_lag)s::int
    OR p.first_week IS NULL OR p.first_week > date_trunc('week', d.first_date)::date
    OR p.first_month IS NULL OR p.first_month > date_trunc('month', d.first_date)::date
 ORDER BY e.theme_id
"""


def select_theme_ids_with_short_history(conn: psycopg.Connection, max_lag: int) -> list[int]:
    rows = conn.execute(SELECT_THEME_IDS_WITH_SHORT_HISTORY_SQL, {"max_lag": max_lag}).fetchall()
    return [theme_id for (theme_id,) in rows]
