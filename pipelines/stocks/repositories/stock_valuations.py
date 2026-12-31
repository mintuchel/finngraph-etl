from __future__ import annotations

from datetime import date

import psycopg

from pipelines.stocks.models import Valuation
from pipelines.stocks.repositories.stocks import COLLECT_TARGET_WHERE

UPSERT_VALUATION_SQL = """
INSERT INTO stock_valuations
  (stock_id, fiscal_year, per, pbr, roe, eps, bps, div, dps, payout_ratio)
VALUES
  (%(stock_id)s, %(fiscal_year)s, %(per)s, %(pbr)s, %(roe)s, %(eps)s, %(bps)s, %(div)s, %(dps)s,
   %(payout_ratio)s)
ON CONFLICT (stock_id, fiscal_year) DO UPDATE
   SET per = EXCLUDED.per, pbr = EXCLUDED.pbr, roe = EXCLUDED.roe, eps = EXCLUDED.eps,
       bps = EXCLUDED.bps, div = EXCLUDED.div, dps = EXCLUDED.dps,
       payout_ratio = EXCLUDED.payout_ratio
"""


def upsert_valuations(
    conn: psycopg.Connection, stock_ids: dict[str, int], valuations: list[Valuation]
) -> None:
    """stocks에 없는 종목(우선주·ETF 등 KRX 전종목 결과)은 버린다."""
    params = []
    for v in valuations:
        if v.ticker not in stock_ids:
            continue
        params.append(
            {
                "stock_id": stock_ids[v.ticker],
                "fiscal_year": v.fiscal_year,
                "per": v.per,
                "pbr": v.pbr,
                "roe": v.roe,
                "eps": v.eps,
                "bps": v.bps,
                "div": v.div,
                "dps": v.dps,
                "payout_ratio": v.payout_ratio,
            }
        )
    with conn.cursor() as cur:
        cur.executemany(UPSERT_VALUATION_SQL, params)


SELECT_TICKERS_WITHOUT_VALUATIONS_SQL = f"""
SELECT s.ticker
  FROM stocks AS s
 WHERE s.exchange IN ('KOSPI', 'KOSDAQ')
   AND {COLLECT_TARGET_WHERE}
   AND NOT EXISTS (SELECT 1 FROM stock_valuations AS v WHERE v.stock_id = s.id)
   AND EXISTS (SELECT 1 FROM stock_candles_daily AS d
                WHERE d.stock_id = s.id AND d.trade_date < %(this_year)s)
 ORDER BY s.ticker
"""


def select_tickers_without_valuations(conn: psycopg.Connection, this_year: date) -> list[str]:
    """this_year 는 올해 1월 1일."""
    rows = conn.execute(SELECT_TICKERS_WITHOUT_VALUATIONS_SQL, {"this_year": this_year}).fetchall()
    return [ticker for (ticker,) in rows]


SELECT_LATEST_FISCAL_YEAR_SQL = """
SELECT max(v.fiscal_year)
  FROM stock_valuations AS v
  JOIN stocks AS s ON s.id = v.stock_id
 WHERE s.exchange IN ('KOSPI', 'KOSDAQ')
"""


def select_latest_fiscal_year(conn: psycopg.Connection) -> int | None:
    """국내 종목의 투자지표가 적재된 가장 최신 연도. 행이 없으면 None."""
    return conn.execute(SELECT_LATEST_FISCAL_YEAR_SQL).fetchone()[0]
