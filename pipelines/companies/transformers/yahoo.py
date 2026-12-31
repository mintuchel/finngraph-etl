"""야후 재무제표 → 원화 손익·재무상태. 모든 연도에 같은 최신 환율을 쓴다."""

from __future__ import annotations

import pandas as pd

from pipelines.common.fiscal import fiscal_year_of
from pipelines.companies.models import BalanceSheet, IncomeStatement

_MARGIN_LIMIT = 10_000_000
_ESTIMATE_BASE_TOLERANCE = 0.05


def _amount(column: pd.Series, *accounts: str) -> float | None:
    """앞 계정이 비어 있으면 다음 계정을 쓴다."""
    for account in accounts:
        value = column.get(account)
        if value is not None and not pd.isna(value):
            return float(value)
    return None


def _krw(amount: float | None, rate: float) -> int | None:
    return round(amount * rate) if amount is not None else None


def _margin(profit: float | None, sales: float | None) -> float | None:
    if profit is None or not sales:
        return None
    margin = round(profit / sales * 100, 4)
    return margin if abs(margin) < _MARGIN_LIMIT else None


def _by_fiscal_year(frame: pd.DataFrame) -> dict[int, pd.Series]:
    return {fiscal_year_of(end.date()): frame[end] for end in sorted(frame.columns)}


def _sales(column: pd.Series) -> float | None:
    """Total Revenue 가 비어 오는 회사(사노피, 최근 결산의 코스트코 등)가 있다."""
    return _amount(column, "Total Revenue", "Operating Revenue")


def to_income_statements(
    income: pd.DataFrame, company_id: int, rate: float
) -> list[IncomeStatement]:
    statements = []
    for year, column in _by_fiscal_year(income).items():
        sales = _sales(column)
        operating_profit = _amount(column, "Operating Income")
        net_profit = _amount(column, "Net Income")
        if sales is None and operating_profit is None:
            continue
        statements.append(
            IncomeStatement(
                company_id=company_id,
                fiscal_year=year,
                is_consensus=False,
                sales=_krw(sales, rate),
                operating_profit=_krw(operating_profit, rate),
                operating_profit_margin=_margin(operating_profit, sales),
                net_profit_margin=_margin(net_profit, sales),
            )
        )
    return statements


def to_consensus(
    estimate: pd.DataFrame, income: pd.DataFrame, company_id: int, rate: float
) -> list[IncomeStatement]:
    """올해(0y)·내년(+1y) 매출 추정치. 이익 추정치는 없어 비워 둔다.

    추정치에는 연도가 없다. 0y 의 전년 매출(yearAgoRevenue)과 같은 실적 연도를 찾아 그다음 해로
    본다. 맞는 해가 없으면 어느 해의 값인지 알 수 없어 버린다. 이미 실적이 나온 해도 버린다.
    """
    actual = {year: _sales(column) for year, column in _by_fiscal_year(income).items()}
    if "0y" not in estimate.index or not actual:
        return []
    year_ago = _amount(estimate.loc["0y"], "yearAgoRevenue")
    if not year_ago:
        return []
    bases = [
        year
        for year, sales in actual.items()
        if sales and abs(sales / year_ago - 1) <= _ESTIMATE_BASE_TOLERANCE
    ]
    if not bases:
        return []

    rows = []
    for offset, period in enumerate(("0y", "+1y"), 1):
        year = max(bases) + offset
        if year <= max(actual) or period not in estimate.index:
            continue
        sales = _amount(estimate.loc[period], "avg")
        if sales is not None:
            rows.append(
                IncomeStatement(company_id, year, True, _krw(sales, rate), None, None, None)
            )
    return rows


def to_balance_sheets(balance: pd.DataFrame, ticker: str, rate: float) -> list[BalanceSheet]:
    """미국 회사는 corp_code 가 없어 그 자리에 ticker 를 넣는다."""
    sheets = []
    for year, column in _by_fiscal_year(balance).items():
        assets = _amount(column, "Total Assets")
        if assets is None:
            continue
        sheets.append(
            BalanceSheet(
                corp_code=ticker,
                fiscal_year=year,
                total_assets=_krw(assets, rate),
                total_equity=_krw(_amount(column, "Stockholders Equity"), rate),
                total_liabilities=_krw(
                    _amount(column, "Total Liabilities Net Minority Interest"), rate
                ),
            )
        )
    return sheets
