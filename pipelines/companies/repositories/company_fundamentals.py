from __future__ import annotations

from dataclasses import asdict

import psycopg

from pipelines.companies.models import BalanceSheet, IncomeStatement

UPSERT_INCOME_SQL = """
INSERT INTO company_fundamentals
  (company_id, fiscal_year, is_consensus, sales, operating_profit,
   operating_profit_margin, net_profit_margin)
VALUES
  (%(company_id)s, %(fiscal_year)s, %(is_consensus)s, %(sales)s, %(operating_profit)s,
   %(operating_profit_margin)s, %(net_profit_margin)s)
ON CONFLICT (company_id, fiscal_year) DO UPDATE
   SET is_consensus = EXCLUDED.is_consensus,
       sales = EXCLUDED.sales,
       operating_profit = EXCLUDED.operating_profit,
       operating_profit_margin = EXCLUDED.operating_profit_margin,
       net_profit_margin = EXCLUDED.net_profit_margin
 WHERE company_fundamentals.is_consensus OR NOT EXCLUDED.is_consensus
"""


def upsert_income_statements(conn: psycopg.Connection, rows: list[IncomeStatement]) -> None:
    with conn.cursor() as cur:
        cur.executemany(UPSERT_INCOME_SQL, [asdict(row) for row in rows])


UPSERT_BALANCE_SQL = """
INSERT INTO company_fundamentals
  (company_id, fiscal_year, total_assets, total_equity, total_liabilities)
VALUES (%(company_id)s, %(fiscal_year)s, %(total_assets)s, %(total_equity)s, %(total_liabilities)s)
ON CONFLICT (company_id, fiscal_year) DO UPDATE
   SET total_assets = EXCLUDED.total_assets,
       total_equity = EXCLUDED.total_equity,
       total_liabilities = EXCLUDED.total_liabilities
"""

COMPUTE_DEBT_RATIO_SQL = """
UPDATE company_fundamentals
   SET debt_ratio = CASE WHEN total_equity > 0
                              AND abs(total_liabilities / total_equity * 100) < 10000000
                         THEN round(total_liabilities / total_equity * 100, 4) END
 WHERE %(company_ids)s::bigint[] IS NULL OR company_id = ANY(%(company_ids)s)
"""


def upsert_balance_sheets(
    conn: psycopg.Connection, corp_to_company: dict[str, int], sheets: list[BalanceSheet]
) -> None:
    params = [
        {
            "company_id": corp_to_company[s.corp_code],
            "fiscal_year": s.fiscal_year,
            "total_assets": s.total_assets,
            "total_equity": s.total_equity,
            "total_liabilities": s.total_liabilities,
        }
        for s in sheets
        if s.corp_code in corp_to_company
    ]
    with conn.cursor() as cur:
        cur.executemany(UPSERT_BALANCE_SQL, params)


def compute_debt_ratios(conn: psycopg.Connection, company_ids: list[int] | None) -> None:
    """자본잠식(equity ≤ 0)이나 값 없음은 NULL."""
    conn.execute(COMPUTE_DEBT_RATIO_SQL, {"company_ids": company_ids})
