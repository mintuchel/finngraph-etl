from __future__ import annotations

import pandas as pd

from pipelines.companies.repositories.companies import select_us_company_ids
from pipelines.companies.repositories.company_fundamentals import (
    upsert_balance_sheets,
    upsert_income_statements,
)
from pipelines.companies.transformers.yahoo import (
    to_balance_sheets,
    to_consensus,
    to_income_statements,
)
from pipelines.stocks.models import UsStock
from pipelines.stocks.repositories.stocks import upsert_us_stocks


def _table(columns: dict[str, dict]) -> pd.DataFrame:
    return pd.DataFrame({pd.Timestamp(k): v for k, v in columns.items()})


INCOME = _table(
    {
        "2026-01-31": {"Total Revenue": None, "Operating Revenue": 200.0, "Operating Income": 100.0, "Net Income": 50.0},
        "2025-01-31": {"Total Revenue": 100.0, "Operating Revenue": 100.0, "Operating Income": None, "Net Income": 20.0},
        "2024-01-31": {"Total Revenue": None, "Operating Revenue": None, "Operating Income": None, "Net Income": None},
    }
)  # fmt: skip


def _estimate(year_ago):
    return pd.DataFrame(
        {"avg": [300.0, 400.0], "yearAgoRevenue": [year_ago, 300.0]}, index=["0y", "+1y"]
    )


def test_income_statements_convert_to_krw_and_fall_back_to_operating_revenue():
    rows = {r.fiscal_year: r for r in to_income_statements(INCOME, 7, 10.0)}

    assert set(rows) == {2025, 2026}
    assert (rows[2026].sales, rows[2026].operating_profit) == (2000, 1000)
    assert (rows[2026].operating_profit_margin, rows[2026].net_profit_margin) == (50.0, 25.0)
    assert rows[2025].operating_profit is None and rows[2025].operating_profit_margin is None


def test_zero_sales_has_no_margin():
    income = _table({"2025-12-31": {"Operating Revenue": 0.0, "Operating Income": -5.0}})
    row = to_income_statements(income, 7, 10.0)[0]
    assert (row.sales, row.operating_profit, row.operating_profit_margin) == (0, -50, None)


def test_consensus_year_follows_the_matching_actual():
    rows = to_consensus(_estimate(200.0), INCOME, 7, 10.0)
    assert [(r.fiscal_year, r.sales, r.is_consensus) for r in rows] == [
        (2027, 3000, True),
        (2028, 4000, True),
    ]


def test_consensus_skips_reported_and_unmatched_years():
    assert [r.fiscal_year for r in to_consensus(_estimate(100.0), INCOME, 7, 1.0)] == [2027]
    assert to_consensus(_estimate(999.0), INCOME, 7, 1.0) == []
    assert to_consensus(_estimate(None), INCOME, 7, 1.0) == []
    assert to_consensus(pd.DataFrame(), INCOME, 7, 1.0) == []


def test_empty_statements_give_no_rows():
    assert to_income_statements(pd.DataFrame(), 7, 1.0) == []
    assert to_balance_sheets(pd.DataFrame(), "X", 1.0) == []


def test_fundamentals_are_stored_for_us_company(db_conn):
    upsert_us_stocks(db_conn, [UsStock("ZZUA", "테스트", "NASDAQ", "ZZUA.O")])
    db_conn.execute(
        "INSERT INTO companies (stock_id, name, country)"
        " SELECT id, '테스트', 'US' FROM stocks WHERE ticker = 'ZZUA'"
    )
    ids = select_us_company_ids(db_conn)
    balance = _table(
        {"2026-01-31": {"Total Assets": 30.0, "Stockholders Equity": 10.0, "Total Liabilities Net Minority Interest": 20.0}}
    )  # fmt: skip
    upsert_income_statements(db_conn, to_income_statements(INCOME, ids["ZZUA"], 10.0))
    upsert_balance_sheets(db_conn, ids, to_balance_sheets(balance, "ZZUA", 10.0))

    row = db_conn.execute(
        "SELECT sales, total_assets, total_equity, total_liabilities, is_consensus"
        " FROM company_fundamentals WHERE company_id = %s AND fiscal_year = 2026",
        (ids["ZZUA"],),
    ).fetchone()
    assert row == (2000, 300, 100, 200, False)
