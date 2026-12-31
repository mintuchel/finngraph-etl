from __future__ import annotations

import json
from pathlib import Path

from pipelines.companies.transformers.stockplus import count_separate_basis, parse_income_statements

FIXTURES = Path(__file__).parents[1] / "fixtures" / "stockplus"


def _load(ticker: str) -> dict:
    return json.loads((FIXTURES / f"statements_{ticker}.json").read_text())


def test_yearly_only_from_start_year_with_consensus():
    rows = parse_income_statements(_load("005930"), company_id=1, start_year=2015)

    years = [r.fiscal_year for r in rows]
    assert min(years) == 2015
    assert years == sorted(set(years))
    actual_2025 = next(r for r in rows if r.fiscal_year == 2025)
    assert actual_2025.is_consensus is False
    assert actual_2025.sales == 333_605_938_000_000
    assert any(r.is_consensus for r in rows)


def test_margin_is_percent_and_amount_is_int():
    payload = {
        "yearly": [
            {
                "baseDate": "2024-12-01T00:00:00.000+00:00",
                "isConsensus": True,
                "sales": 224808545454545.44,
                "operatingProfit": 11467851000000.0,
                "operatingProfitMarginRate": 0.05793,
                "netProfitMarginRate": None,
            }
        ]
    }

    row = parse_income_statements(payload, company_id=7, start_year=2015)[0]

    assert row.sales == 224_808_545_454_545
    assert row.operating_profit_margin == 5.793
    assert row.net_profit_margin is None
    assert row.company_id == 7 and row.is_consensus is True


def test_count_separate_basis_counts_yearly_isconnect_false_rows():
    payload = {
        "yearly": [
            {"baseDate": "2014-12-01T00:00:00.000+00:00", "isConsensus": False, "isConnect": False},
            {"baseDate": "2015-12-01T00:00:00.000+00:00", "isConsensus": False, "isConnect": False},
            {"baseDate": "2016-12-01T00:00:00.000+00:00", "isConsensus": False, "isConnect": True},
            {"baseDate": "2017-12-01T00:00:00.000+00:00", "isConsensus": False, "isConnect": False},
            {"baseDate": "2018-12-01T00:00:00.000+00:00", "isConsensus": True, "isConnect": None},
        ]
    }

    assert count_separate_basis(payload, start_year=2015) == 2


def test_count_separate_basis_zero_when_none_separate():
    rows = parse_income_statements(_load("005930"), company_id=1, start_year=2015)
    payload = _load("005930")

    assert count_separate_basis(payload, start_year=2015) == 0
    assert rows


def test_financial_holding_consensus_keeps_nulls():
    rows = parse_income_statements(_load("105560"), company_id=1, start_year=2015)

    consensus = [r for r in rows if r.is_consensus]
    assert consensus
    assert all(r.operating_profit is not None for r in consensus)
    assert all(r.sales is None and r.operating_profit_margin is None for r in consensus)
