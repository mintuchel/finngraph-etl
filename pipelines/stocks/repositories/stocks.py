from __future__ import annotations

from collections.abc import Sequence
from dataclasses import asdict
from decimal import Decimal

import psycopg
from psycopg.rows import dict_row

from pipelines.stocks.models import (
    MasterStock,
    StockIndicators,
    StockQuote,
    UsStock,
    UsStockSnapshot,
)

UPSERT_STOCK_SQL = """
INSERT INTO stocks (name, ticker, isin, exchange, is_krx100, is_krx300, is_kosdaq150)
VALUES (%(name)s, %(ticker)s, %(isin)s, %(exchange)s,
        %(is_krx100)s, %(is_krx300)s, %(is_kosdaq150)s)
ON CONFLICT (isin) DO UPDATE
   SET ticker = EXCLUDED.ticker, exchange = EXCLUDED.exchange,
       is_krx100 = EXCLUDED.is_krx100, is_krx300 = EXCLUDED.is_krx300,
       is_kosdaq150 = EXCLUDED.is_kosdaq150
 WHERE (stocks.ticker, stocks.exchange,
        stocks.is_krx100, stocks.is_krx300, stocks.is_kosdaq150)
       IS DISTINCT FROM (EXCLUDED.ticker, EXCLUDED.exchange,
                         EXCLUDED.is_krx100, EXCLUDED.is_krx300, EXCLUDED.is_kosdaq150)
"""

UPDATE_EXISTING_STOCK_SQL = """
UPDATE stocks
   SET ticker = %(ticker)s, exchange = %(exchange)s,
       is_krx100 = %(is_krx100)s, is_krx300 = %(is_krx300)s, is_kosdaq150 = %(is_kosdaq150)s
 WHERE isin = %(isin)s
   AND (ticker, exchange, is_krx100, is_krx300, is_kosdaq150)
       IS DISTINCT FROM (%(ticker)s, %(exchange)s,
                         %(is_krx100)s, %(is_krx300)s, %(is_kosdaq150)s)
"""

SELECT_DOMESTIC_STOCK_IDS_SQL = """
SELECT ticker, id FROM stocks
 WHERE exchange IN ('KOSPI', 'KOSDAQ')
   AND (%(tickers)s::text[] IS NULL OR ticker = ANY(%(tickers)s))
"""

COLLECT_TARGET_WHERE = "(is_krx300 OR is_kosdaq150)"

SELECT_DOMESTIC_COLLECT_TARGET_IDS_SQL = f"""
SELECT ticker, id FROM stocks
 WHERE exchange IN ('KOSPI', 'KOSDAQ')
   AND CASE WHEN %(tickers)s::text[] IS NULL THEN {COLLECT_TARGET_WHERE}
            ELSE ticker = ANY(%(tickers)s) END
"""

SELECT_ALL_STOCK_IDS_SQL = """
SELECT ticker, id FROM stocks
"""

SELECT_NAMES_BY_ID_SQL = "SELECT id, name FROM stocks WHERE id = ANY(%(stock_ids)s)"

SELECT_DOMESTIC_STOCK_NAMES_SQL = """
SELECT ticker, name FROM stocks
 WHERE exchange IN ('KOSPI', 'KOSDAQ')
   AND (%(tickers)s::text[] IS NULL OR ticker = ANY(%(tickers)s))
"""

UPDATE_QUOTE_SQL = """
UPDATE stocks
   SET change_rate = %(change_rate)s,
       market_cap = %(market_cap)s
 WHERE id = %(stock_id)s
"""

UPDATE_INDICATORS_SQL = """
UPDATE stocks
   SET per = %(per)s,
       eps = %(eps)s,
       pbr = %(pbr)s,
       bps = %(bps)s,
       roe = %(roe)s,
       week52_high = %(week52_high)s,
       week52_low = %(week52_low)s,
       dps = %(dps)s,
       div = %(div)s,
       listed_shares = %(listed_shares)s
 WHERE id = %(stock_id)s
"""


def upsert_stocks(conn: psycopg.Connection, stocks: list[MasterStock]) -> None:
    with conn.cursor() as cur:
        cur.executemany(UPSERT_STOCK_SQL, [asdict(stock) for stock in stocks])


def update_existing_stocks(conn: psycopg.Connection, stocks: list[MasterStock]) -> None:
    """isin 이 이미 있는 행만 갱신한다. 없는 종목은 만들지 않는다."""
    with conn.cursor() as cur:
        cur.executemany(UPDATE_EXISTING_STOCK_SQL, [asdict(stock) for stock in stocks])


def select_stock_ids(conn: psycopg.Connection, tickers: list[str] | None = None) -> dict[str, int]:
    """국내 종목 전체(또는 지정한 ticker). 지수 편입과 무관하게 이미 들어온 종목을 모두 돌려준다.
    미국 종목은 select_us_stock_ids 로 따로 고른다."""
    rows = conn.execute(SELECT_DOMESTIC_STOCK_IDS_SQL, {"tickers": tickers}).fetchall()
    return {ticker: stock_id for ticker, stock_id in rows}


def select_all_stock_ids(conn: psycopg.Connection) -> dict[str, int]:
    """국내·미국 전체 종목의 ticker → id."""
    rows = conn.execute(SELECT_ALL_STOCK_IDS_SQL).fetchall()
    return {ticker: stock_id for ticker, stock_id in rows}


def select_collect_target_ids(
    conn: psycopg.Connection, tickers: list[str] | None = None
) -> dict[str, int]:
    """수집 대상 종목. tickers 가 없으면 KRX300·KOSDAQ150 편입 종목, 있으면 그 종목(편입 무관)."""
    rows = conn.execute(SELECT_DOMESTIC_COLLECT_TARGET_IDS_SQL, {"tickers": tickers}).fetchall()
    return {ticker: stock_id for ticker, stock_id in rows}


def select_names_by_id(conn: psycopg.Connection, stock_ids: list[int]) -> dict[int, str]:
    """stock_id → 종목명 (국내·미국). 없는 id 는 빠진다. 뉴스 검색어(종목명,키워드)에 쓴다."""
    if not stock_ids:
        return {}
    rows = conn.execute(SELECT_NAMES_BY_ID_SQL, {"stock_ids": list(stock_ids)}).fetchall()
    return {stock_id: name for stock_id, name in rows}


def select_stock_names(
    conn: psycopg.Connection, tickers: list[str] | None = None
) -> dict[str, str]:
    """크롤링한 종목을 대조할 때 쓴다 (테마 편입 종목은 티커·이름이 모두 맞아야 남긴다)."""
    rows = conn.execute(SELECT_DOMESTIC_STOCK_NAMES_SQL, {"tickers": tickers}).fetchall()
    return {ticker: name for ticker, name in rows}


def update_quotes(
    conn: psycopg.Connection, stock_ids: dict[str, int], quotes: list[StockQuote]
) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            UPDATE_QUOTE_SQL,
            [{**asdict(q), "stock_id": stock_ids[q.ticker]} for q in quotes],
        )


def update_indicators(
    conn: psycopg.Connection, stock_ids: dict[str, int], indicators: list[StockIndicators]
) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            UPDATE_INDICATORS_SQL,
            [{**asdict(i), "stock_id": stock_ids[i.ticker]} for i in indicators],
        )


UPDATE_PERIOD_CHANGE_RATES_SQL = """
UPDATE stocks AS s
   SET change_rate_1w = r.w1,
       change_rate_1m = r.m1,
       change_rate_3m = r.m3,
       change_rate_base_date = r.base_date
  FROM (
    SELECT s.id,
           c.trade_date AS base_date,
           CASE WHEN w.close > 0 THEN ROUND((c.close / w.close - 1) * 100, 2) END AS w1,
           CASE WHEN m.close > 0 THEN ROUND((c.close / m.close - 1) * 100, 2) END AS m1,
           CASE WHEN q.close > 0 THEN ROUND((c.close / q.close - 1) * 100, 2) END AS m3
      FROM stocks AS s
      JOIN LATERAL (
           SELECT d.trade_date, d.close FROM stock_candles_daily AS d
            WHERE d.stock_id = s.id AND d.close IS NOT NULL
            ORDER BY d.trade_date DESC LIMIT 1
      ) AS c ON true
      LEFT JOIN LATERAL (
           SELECT d.close FROM stock_candles_daily AS d
            WHERE d.stock_id = s.id AND d.trade_date <= c.trade_date - 7
            ORDER BY d.trade_date DESC LIMIT 1
      ) AS w ON true
      LEFT JOIN LATERAL (
           SELECT d.close FROM stock_candles_daily AS d
            WHERE d.stock_id = s.id AND d.trade_date <= c.trade_date - 30
            ORDER BY d.trade_date DESC LIMIT 1
      ) AS m ON true
      LEFT JOIN LATERAL (
           SELECT d.close FROM stock_candles_daily AS d
            WHERE d.stock_id = s.id AND d.trade_date <= c.trade_date - 90
            ORDER BY d.trade_date DESC LIMIT 1
      ) AS q ON true
     WHERE (%(tickers)s::text[] IS NULL OR s.ticker = ANY(%(tickers)s))
       AND (%(exchanges)s::text[] IS NULL OR s.exchange = ANY(%(exchanges)s))
  ) AS r
 WHERE s.id = r.id
   AND (s.change_rate_1w, s.change_rate_1m, s.change_rate_3m, s.change_rate_base_date)
       IS DISTINCT FROM (r.w1, r.m1, r.m3, r.base_date)
"""


def update_period_change_rates(
    conn: psycopg.Connection,
    tickers: list[str] | None = None,
    exchanges: Sequence[str] | None = None,
) -> int:
    """stocks.change_rate_1w/1m/3m·change_rate_base_date 를 최신 일봉 기준으로 다시 쓴다.
    값이 바뀐 행 수를 돌려준다. 일봉이 없는 종목은 건드리지 않는다."""
    params = {"tickers": tickers, "exchanges": list(exchanges) if exchanges else None}
    return conn.execute(UPDATE_PERIOD_CHANGE_RATES_SQL, params).rowcount


SELECT_KRX100_STOCK_IDS_SQL = "SELECT id FROM stocks WHERE is_krx100 ORDER BY id"


def select_krx100_stock_ids(conn: psycopg.Connection) -> list[int]:
    return [stock_id for (stock_id,) in conn.execute(SELECT_KRX100_STOCK_IDS_SQL).fetchall()]


UPSERT_US_STOCK_SQL = """
INSERT INTO stocks (name, ticker, exchange, isin)
VALUES (%(name)s, %(ticker)s::varchar, %(exchange)s,
        (SELECT %(isin)s::varchar
          WHERE NOT EXISTS (SELECT 1 FROM stocks AS o
                             WHERE o.isin = %(isin)s::varchar
                               AND o.ticker <> %(ticker)s::varchar)))
ON CONFLICT (ticker) DO UPDATE
   SET exchange = EXCLUDED.exchange,
       isin = COALESCE(EXCLUDED.isin, stocks.isin)
 WHERE stocks.exchange IN ('NASDAQ', 'NYSE', 'AMEX')
   AND (stocks.exchange, stocks.isin)
       IS DISTINCT FROM (EXCLUDED.exchange, COALESCE(EXCLUDED.isin, stocks.isin))
"""

RENAME_US_TICKER_SQL = """
UPDATE stocks
   SET ticker = %(ticker)s::varchar
 WHERE isin = %(isin)s::varchar
   AND ticker <> %(ticker)s::varchar
   AND exchange IN ('NASDAQ', 'NYSE', 'AMEX')
   AND NOT EXISTS (SELECT 1 FROM stocks AS o WHERE o.ticker = %(ticker)s::varchar)
"""

SELECT_US_STOCK_IDS_SQL = """
SELECT exchange, ticker, id FROM stocks
 WHERE exchange IN ('NASDAQ', 'NYSE', 'AMEX')
 ORDER BY exchange, ticker
"""

UPDATE_US_SNAPSHOT_SQL = """
UPDATE stocks
   SET market_cap = %(market_cap)s,
       change_rate = %(change_rate)s,
       per = %(per)s,
       eps = %(eps)s,
       pbr = %(pbr)s,
       bps = %(bps)s,
       roe = %(roe)s,
       week52_high = %(week52_high)s,
       week52_low = %(week52_low)s,
       dps = %(dps)s,
       div = %(div)s,
       listed_shares = %(listed_shares)s
 WHERE id = %(stock_id)s
"""


def upsert_us_stocks(conn: psycopg.Connection, stocks: list[UsStock]) -> None:
    """새 종목의 이름·티커·거래소·ISIN 을 넣는다. 이미 있는 종목은 이름을 그대로 두고 거래소와
    ISIN 만 최신으로 고친다. 목록에서 빠진 종목은 지우지 않는다.

    키는 ticker 다. ISIN 은 본사 이전·주식 병합으로 바뀔 수 있다. 같은 ISIN 이 새 ticker 로 오면
    심볼 변경이므로 새 행을 만들지 않고 그 행의 ticker 를 고친다.
    """
    params = [
        {"name": s.name, "ticker": s.ticker, "exchange": s.exchange, "isin": s.isin} for s in stocks
    ]
    with conn.cursor() as cur:
        cur.executemany(RENAME_US_TICKER_SQL, [p for p in params if p["isin"]])
        cur.executemany(UPSERT_US_STOCK_SQL, params)


SELECT_STOCK_IDS_BY_EXCHANGE_SQL = """
SELECT id FROM stocks
 WHERE exchange = ANY(%(exchanges)s)
   AND (%(tickers)s::text[] IS NULL OR ticker = ANY(%(tickers)s))
"""


def select_stock_ids_by_exchange(
    conn: psycopg.Connection, exchanges: Sequence[str], tickers: list[str] | None = None
) -> list[int]:
    params = {"exchanges": list(exchanges), "tickers": tickers}
    rows = conn.execute(SELECT_STOCK_IDS_BY_EXCHANGE_SQL, params).fetchall()
    return [stock_id for (stock_id,) in rows]


UPDATE_CHANGE_RATE_SQL = "UPDATE stocks SET change_rate = %(change_rate)s WHERE id = %(stock_id)s"


def update_change_rates(conn: psycopg.Connection, change_rates: dict[int, Decimal]) -> None:
    """stock_id → 전일 대비 등락률(%)."""
    with conn.cursor() as cur:
        cur.executemany(
            UPDATE_CHANGE_RATE_SQL,
            [{"stock_id": i, "change_rate": rate} for i, rate in change_rates.items()],
        )


def select_us_stock_ids(conn: psycopg.Connection) -> dict[tuple[str, str], int]:
    """stocks 에 들어온 미국 종목 전체의 (exchange, ticker) → id."""
    rows = conn.execute(SELECT_US_STOCK_IDS_SQL).fetchall()
    return {(exchange, ticker): stock_id for exchange, ticker, stock_id in rows}


def update_us_snapshots(
    conn: psycopg.Connection,
    stock_ids: dict[tuple[str, str], int],
    snapshots: list[UsStockSnapshot],
) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            UPDATE_US_SNAPSHOT_SQL,
            [{**asdict(s), "stock_id": stock_ids[(s.exchange, s.ticker)]} for s in snapshots],
        )


SELECT_GRAPH_STOCKS_SQL = """
SELECT id AS stock_id, ticker, name, exchange, is_krx100, is_krx300, is_kosdaq150
  FROM stocks
 ORDER BY id
"""


def select_graph_stocks(conn: psycopg.Connection) -> list[dict]:
    """Stock 노드로 올릴 전 종목. 키는 노드 속성 이름과 같다."""
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(SELECT_GRAPH_STOCKS_SQL).fetchall()
