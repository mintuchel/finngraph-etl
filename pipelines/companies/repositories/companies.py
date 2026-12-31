from __future__ import annotations

from dataclasses import asdict

import psycopg

from pipelines.companies.models import CompanyTarget, DartCorp, UsCompany
from pipelines.stocks.repositories.stocks import COLLECT_TARGET_WHERE

UPSERT_COMPANY_SQL = """
INSERT INTO companies (name, corp_code, image_url, country)
VALUES (%(name)s, %(corp_code)s, %(image_url)s, 'KR')
ON CONFLICT (corp_code) DO UPDATE
   SET name = EXCLUDED.name,
       image_url = EXCLUDED.image_url
 WHERE (companies.name, companies.image_url)
       IS DISTINCT FROM (EXCLUDED.name, EXCLUDED.image_url)
"""

LINK_STOCK_SQL = """
UPDATE companies AS c
   SET stock_id = s.id
  FROM stocks AS s
 WHERE c.corp_code = %(corp_code)s
   AND s.ticker = %(stock_code)s
   AND c.stock_id IS DISTINCT FROM s.id
   AND NOT EXISTS (
         SELECT 1 FROM companies AS o
          WHERE o.stock_id = s.id AND o.id <> c.id)
"""

SELECT_TARGETS_SQL = f"""
SELECT c.id, s.ticker, c.corp_code
  FROM companies AS c
  JOIN stocks AS s ON s.id = c.stock_id
 WHERE CASE WHEN %(tickers)s::text[] IS NULL THEN {COLLECT_TARGET_WHERE}
            ELSE s.ticker = ANY(%(tickers)s) END
 ORDER BY s.ticker
"""

SELECT_TARGETS_WITHOUT_FUNDAMENTALS_SQL = f"""
SELECT c.id, s.ticker, c.corp_code
  FROM companies AS c
  JOIN stocks AS s ON s.id = c.stock_id
 WHERE {COLLECT_TARGET_WHERE}
   AND (NOT EXISTS (
              SELECT 1 FROM company_fundamentals AS f
               WHERE f.company_id = c.id
                 AND (f.sales IS NOT NULL OR f.operating_profit IS NOT NULL))
        OR NOT EXISTS (
              SELECT 1 FROM company_fundamentals AS f
               WHERE f.company_id = c.id AND f.total_assets IS NOT NULL))
 ORDER BY s.ticker
"""

UPDATE_DESCRIPTION_SQL = "UPDATE companies SET description = %s WHERE id = %s"


def upsert_companies(conn: psycopg.Connection, corps: list[DartCorp]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            UPSERT_COMPANY_SQL,
            [{"name": c.name, "corp_code": c.corp_code, "image_url": c.image_url} for c in corps],
        )


def link_stocks(conn: psycopg.Connection, corps: list[DartCorp]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            LINK_STOCK_SQL,
            [{"corp_code": c.corp_code, "stock_code": c.stock_code} for c in corps if c.stock_code],
        )


def select_company_targets(
    conn: psycopg.Connection, tickers: list[str] | None = None
) -> list[CompanyTarget]:
    rows = conn.execute(SELECT_TARGETS_SQL, {"tickers": tickers}).fetchall()
    return [CompanyTarget(company_id=r[0], ticker=r[1], corp_code=r[2]) for r in rows]


def select_company_targets_without_fundamentals(conn: psycopg.Connection) -> list[CompanyTarget]:
    rows = conn.execute(SELECT_TARGETS_WITHOUT_FUNDAMENTALS_SQL).fetchall()
    return [CompanyTarget(company_id=r[0], ticker=r[1], corp_code=r[2]) for r in rows]


def update_descriptions(conn: psycopg.Connection, values: list[tuple[int, str]]) -> None:
    with conn.cursor() as cur:
        cur.executemany(UPDATE_DESCRIPTION_SQL, [(text, cid) for cid, text in values])


UPSERT_US_COMPANY_SQL = """
INSERT INTO companies (stock_id, name, description, image_url, country)
SELECT s.id, %(name)s, %(description)s, %(image_url)s, 'US'
  FROM stocks AS s
 WHERE s.exchange = %(exchange)s AND s.ticker = %(ticker)s
ON CONFLICT (stock_id) DO UPDATE
   SET name = EXCLUDED.name,
       description = EXCLUDED.description,
       image_url = EXCLUDED.image_url,
       country = EXCLUDED.country
 WHERE (companies.name, companies.description, companies.image_url, companies.country)
       IS DISTINCT FROM (EXCLUDED.name, EXCLUDED.description, EXCLUDED.image_url, EXCLUDED.country)
"""


def upsert_us_companies(conn: psycopg.Connection, companies: list[UsCompany]) -> None:
    """stocks 에 종목이 없으면 아무 행도 만들지 않는다 (sync_us_master 가 먼저 돌아야 한다)."""
    with conn.cursor() as cur:
        cur.executemany(UPSERT_US_COMPANY_SQL, [asdict(c) for c in companies])


SELECT_US_COMPANY_IDS_SQL = """
SELECT s.ticker, c.id
  FROM companies AS c
  JOIN stocks AS s ON s.id = c.stock_id
 WHERE s.exchange IN ('NASDAQ', 'NYSE', 'AMEX')
 ORDER BY s.ticker
"""


def select_us_company_ids(conn: psycopg.Connection) -> dict[str, int]:
    """미국 회사의 ticker → company_id."""
    return dict(conn.execute(SELECT_US_COMPANY_IDS_SQL).fetchall())
