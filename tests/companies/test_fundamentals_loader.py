from __future__ import annotations

from pipelines.companies.models import BalanceSheet, IncomeStatement
from pipelines.companies.repositories.company_fundamentals import (
    compute_debt_ratios,
    upsert_balance_sheets,
    upsert_income_statements,
)


def _company(conn) -> int:
    return conn.execute(
        "INSERT INTO companies (name, corp_code) VALUES ('테스트', '99999998') RETURNING id"
    ).fetchone()[0]


def _row(company_id: int, consensus: bool, sales: int) -> IncomeStatement:
    return IncomeStatement(company_id, 2026, consensus, sales, 1, 1.0, 1.0)


def _sales(conn, company_id: int):
    return conn.execute(
        "SELECT is_consensus, sales FROM company_fundamentals WHERE company_id = %s",
        (company_id,),
    ).fetchone()


def test_actual_overwrites_consensus(db_conn):
    cid = _company(db_conn)
    upsert_income_statements(db_conn, [_row(cid, True, 100)])
    upsert_income_statements(db_conn, [_row(cid, False, 200)])

    assert _sales(db_conn, cid) == (False, 200)


def test_consensus_never_overwrites_actual(db_conn):
    cid = _company(db_conn)
    upsert_income_statements(db_conn, [_row(cid, False, 200)])
    upsert_income_statements(db_conn, [_row(cid, True, 999)])

    assert _sales(db_conn, cid) == (False, 200)


def test_balance_sheet_keeps_income_columns_and_ratio(db_conn):
    cid = _company(db_conn)
    upsert_income_statements(db_conn, [IncomeStatement(cid, 2025, False, 500, 50, 10.0, 8.0)])
    upsert_balance_sheets(
        db_conn, {"99999998": cid}, [BalanceSheet("99999998", 2025, 1000, 400, 600)]
    )
    upsert_balance_sheets(db_conn, {"99999998": cid}, [BalanceSheet("99999998", 2024, 900, 0, 900)])
    compute_debt_ratios(db_conn, [cid])

    rows = db_conn.execute(
        """SELECT fiscal_year, sales, total_assets, debt_ratio, is_consensus
             FROM company_fundamentals WHERE company_id = %s ORDER BY fiscal_year""",
        (cid,),
    ).fetchall()
    assert rows == [(2024, None, 900, None, False), (2025, 500, 1000, 150, False)]


def test_debt_ratio_overflow_becomes_null(db_conn):
    cid = _company(db_conn)
    upsert_balance_sheets(
        db_conn, {"99999998": cid}, [BalanceSheet("99999998", 2025, 100001, 1, 100000)]
    )
    compute_debt_ratios(db_conn, [cid])

    row = db_conn.execute(
        "SELECT debt_ratio FROM company_fundamentals WHERE company_id = %s", (cid,)
    ).fetchone()
    assert row == (None,)
