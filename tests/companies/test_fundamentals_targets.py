"""재무 백필의 대상 선정. DB 테스트는 로컬 ETL DB 가 필요하다(없으면 skip)."""

from __future__ import annotations

from contextlib import contextmanager

import pytest

import pipelines.companies.jobs.company_chunks as chunks_job
from pipelines.common.failures import UpstreamDataMissing
from pipelines.companies.models import CompanyTarget
from pipelines.companies.repositories.companies import (
    select_company_targets_without_fundamentals,
)


def _targets(*tickers: str) -> list[CompanyTarget]:
    return [CompanyTarget(i, ticker, f"{i:08d}") for i, ticker in enumerate(tickers, 1)]


def _stub(monkeypatch, companies, missing) -> None:
    @contextmanager
    def fake_connection():
        yield object()

    monkeypatch.setattr(chunks_job, "connection", fake_connection)
    monkeypatch.setattr(chunks_job, "select_company_targets", lambda conn: companies)
    monkeypatch.setattr(
        chunks_job, "select_company_targets_without_fundamentals", lambda conn: missing
    )


def test_chunks_only_companies_without_fundamentals(monkeypatch):
    _stub(monkeypatch, _targets("000660", "005930", "035720", "036930"), _targets("a", "b", "c"))

    assert chunks_job.company_ticker_chunks(size=2) == [["a", "b"], ["c"]]


def test_refetch_all_chunks_every_company(monkeypatch):
    _stub(monkeypatch, _targets("000660", "005930", "035720"), _targets("035720"))

    chunks = chunks_job.company_ticker_chunks(refetch_all=True, size=2)

    assert chunks == [["000660", "005930"], ["035720"]]


def test_nothing_missing_returns_no_chunks(monkeypatch):
    _stub(monkeypatch, _targets("005930"), [])

    assert chunks_job.company_ticker_chunks() == []


def test_no_company_at_all_fails(monkeypatch):
    _stub(monkeypatch, [], [])

    with pytest.raises(UpstreamDataMissing, match="companies_kr_master_sync"):
        chunks_job.company_ticker_chunks()


def test_select_targets_missing_either_income_or_balance(db_conn):
    def company(n: int, krx300: bool = True) -> int:
        stock_id = db_conn.execute(
            "INSERT INTO stocks (ticker, isin, name, exchange, is_krx300)"
            " VALUES (%s, %s, %s, 'KOSPI', %s) RETURNING id",
            (f"99990{n}", f"KR799990{n}000", f"테스트{n}", krx300),
        ).fetchone()[0]
        return db_conn.execute(
            "INSERT INTO companies (stock_id, name, corp_code) VALUES (%s, %s, %s) RETURNING id",
            (stock_id, f"테스트{n}", f"9999990{n}"),
        ).fetchone()[0]

    def fundamentals(company_id: int, year: int, sales: int | None, assets: int | None) -> None:
        db_conn.execute(
            "INSERT INTO company_fundamentals (company_id, fiscal_year, sales, total_assets)"
            " VALUES (%s, %s, %s, %s)",
            (company_id, year, sales, assets),
        )

    company(1)
    fundamentals(company(2), 2025, 100, None)
    fundamentals(company(3), 2025, None, 100)
    complete = company(4)
    fundamentals(complete, 2024, 100, None)
    fundamentals(complete, 2025, None, 100)
    company(5, krx300=False)

    found = {t.ticker for t in select_company_targets_without_fundamentals(db_conn)}
    assert {t for t in found if t.startswith("99990")} == {"999901", "999902", "999903"}
