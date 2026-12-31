from __future__ import annotations

from pydantic import BaseModel

from pipelines.companies.models import IncomeStatement


class _YearlyRow(BaseModel):
    baseDate: str
    isConsensus: bool
    isConnect: bool | None = None
    sales: float | None = None
    operatingProfit: float | None = None
    operatingProfitMarginRate: float | None = None
    netProfitMarginRate: float | None = None


class _Statements(BaseModel):
    yearly: list[_YearlyRow]


def parse_income_statements(
    payload: dict, company_id: int, start_year: int
) -> list[IncomeStatement]:
    """연간만. 컨센서스도 담고, 비어 오는 값은 NULL로 둔다. 비율은 %로 바꾼다."""
    rows = []
    for row in _Statements.model_validate(payload).yearly:
        year = int(row.baseDate[:4])
        if year < start_year:
            continue
        rows.append(
            IncomeStatement(
                company_id=company_id,
                fiscal_year=year,
                is_consensus=row.isConsensus,
                sales=_amount(row.sales),
                operating_profit=_amount(row.operatingProfit),
                operating_profit_margin=_percent(row.operatingProfitMarginRate),
                net_profit_margin=_percent(row.netProfitMarginRate),
            )
        )
    return rows


def count_separate_basis(payload: dict, start_year: int) -> int:
    """연결이 아닌 별도 기준(isConnect=false)으로 온 연간 행 개수.

    잡에서 건별로 로그를 찍으면 너무 시끄러워서, 회사별로 세어 잡이 총합만 한 줄 로깅하게 한다.
    parse_income_statements와 같은 start_year 필터를 적용해 개수가 일치하도록 맞춘다.
    """
    return sum(
        1
        for row in _Statements.model_validate(payload).yearly
        if int(row.baseDate[:4]) >= start_year and row.isConnect is False
    )


def _amount(value: float | None) -> int | None:
    return round(value) if value is not None else None


def _percent(value: float | None) -> float | None:
    return round(value * 100, 4) if value is not None else None
