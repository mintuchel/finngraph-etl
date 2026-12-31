from __future__ import annotations

import psycopg

SELECT_EXISTING_THEMES_SQL = """
SELECT t.name, s.ticker
  FROM themes t
  LEFT JOIN theme_stocks ts ON ts.theme_id = t.id
  LEFT JOIN stocks s ON s.id = ts.stock_id
"""

UPSERT_THEME_SQL = """
INSERT INTO themes (name, description, sources)
VALUES (%(name)s, %(description)s, %(sources)s::text[])
ON CONFLICT (name) DO UPDATE
   SET sources = themes.sources || ARRAY(
         SELECT s FROM unnest(EXCLUDED.sources) AS s WHERE NOT (s = ANY(themes.sources)))
RETURNING id
"""


def select_existing_themes(conn: psycopg.Connection) -> dict[str, set[str]]:
    existing: dict[str, set[str]] = {}
    for name, ticker in conn.execute(SELECT_EXISTING_THEMES_SQL).fetchall():
        stocks = existing.setdefault(name, set())
        if ticker:
            stocks.add(ticker)
    return existing


def upsert_theme(conn: psycopg.Connection, name: str, description: str, sources: list[str]) -> int:
    """테마 한 행을 넣거나 sources를 늘리고 id를 돌려준다."""
    return conn.execute(
        UPSERT_THEME_SQL, {"name": name, "description": description, "sources": sources}
    ).fetchone()[0]


UPDATE_PERIOD_CHANGE_RATES_SQL = """
UPDATE themes AS t
   SET change_rate_1w = r.w1,
       change_rate_1m = r.m1,
       change_rate_3m = r.m3,
       change_rate_base_date = r.base_date
  FROM (
    SELECT t.id,
           c.trade_date AS base_date,
           CASE WHEN w.close > 0 THEN ROUND((c.close / w.close - 1) * 100, 2) END AS w1,
           CASE WHEN m.close > 0 THEN ROUND((c.close / m.close - 1) * 100, 2) END AS m1,
           CASE WHEN q.close > 0 THEN ROUND((c.close / q.close - 1) * 100, 2) END AS m3
      FROM themes AS t
      JOIN LATERAL (
           SELECT d.trade_date, d.close FROM theme_candles_daily AS d
            WHERE d.theme_id = t.id AND d.close IS NOT NULL
            ORDER BY d.trade_date DESC LIMIT 1
      ) AS c ON true
      LEFT JOIN LATERAL (
           SELECT d.close FROM theme_candles_daily AS d
            WHERE d.theme_id = t.id AND d.trade_date <= c.trade_date - 7
            ORDER BY d.trade_date DESC LIMIT 1
      ) AS w ON true
      LEFT JOIN LATERAL (
           SELECT d.close FROM theme_candles_daily AS d
            WHERE d.theme_id = t.id AND d.trade_date <= c.trade_date - 30
            ORDER BY d.trade_date DESC LIMIT 1
      ) AS m ON true
      LEFT JOIN LATERAL (
           SELECT d.close FROM theme_candles_daily AS d
            WHERE d.theme_id = t.id AND d.trade_date <= c.trade_date - 90
            ORDER BY d.trade_date DESC LIMIT 1
      ) AS q ON true
     WHERE %(theme_ids)s::bigint[] IS NULL OR t.id = ANY(%(theme_ids)s)
  ) AS r
 WHERE t.id = r.id
   AND (t.change_rate_1w, t.change_rate_1m, t.change_rate_3m, t.change_rate_base_date)
       IS DISTINCT FROM (r.w1, r.m1, r.m3, r.base_date)
"""


def update_period_change_rates(conn: psycopg.Connection, theme_ids: list[int] | None = None) -> int:
    """themes.change_rate_1w/1m/3m·change_rate_base_date 를 최신 테마 일봉 기준으로 다시 쓴다.
    값이 바뀐 행 수를 돌려준다. 일봉이 없는 테마는 건드리지 않는다."""
    return conn.execute(UPDATE_PERIOD_CHANGE_RATES_SQL, {"theme_ids": theme_ids}).rowcount
