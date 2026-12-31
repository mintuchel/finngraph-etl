from __future__ import annotations

import pytest

import pipelines.companies.jobs.backfill_balance_sheets as balance_job
from pipelines.common.clients.http import Blocked
from pipelines.common.failures import AuthError
from pipelines.companies.extractors.dart import DartError, DartUnavailable
from pipelines.companies.models import CompanyTarget

TARGETS = [
    CompanyTarget(company_id=1, ticker="005930", corp_code="00126380"),
    CompanyTarget(company_id=2, ticker="000660", corp_code="00164779"),
]
ROW = {
    "corp_code": "00126380",
    "sj_div": "BS",
    "fs_div": "CFS",
    "account_nm": "자산총계",
    "thstrm_amount": "1000",
}


class _DummyConn:
    def __enter__(self):
        return None

    def __exit__(self, *exc_info):
        return False


class _Settings:
    dart_api_key = "test-key"


def test_run_commits_each_call_before_blocked(monkeypatch):
    def fake_fetch(client, api_key, corp_codes, year):
        if year == 2017:
            raise Blocked("429 /fnlttMultiAcnt")
        return [{**ROW, "bsns_year": str(year)}]

    committed: list[tuple[int, list]] = []
    monkeypatch.setattr(balance_job, "get_settings", lambda: _Settings())
    monkeypatch.setattr(balance_job, "fetch_multi_accounts", fake_fetch)
    monkeypatch.setattr(balance_job, "select_company_targets", lambda conn, tickers: TARGETS)
    monkeypatch.setattr(
        balance_job,
        "upsert_balance_sheets",
        lambda conn, mapping, sheets: committed.append((sheets[0].fiscal_year, sheets)),
    )
    monkeypatch.setattr(balance_job, "connection", lambda: _DummyConn())

    with pytest.raises(Blocked):
        balance_job.backfill_balance_sheets(start_year=2015)

    assert [year for year, _ in committed] == [2015, 2016]


def _run_with(monkeypatch, fake_fetch) -> list[int]:
    committed: list[int] = []
    monkeypatch.setattr(balance_job, "get_settings", lambda: _Settings())
    monkeypatch.setattr(balance_job, "fetch_multi_accounts", fake_fetch)
    monkeypatch.setattr(balance_job, "select_company_targets", lambda conn, tickers: TARGETS)
    monkeypatch.setattr(
        balance_job,
        "upsert_balance_sheets",
        lambda conn, mapping, sheets: committed.append(sheets[0].fiscal_year),
    )
    monkeypatch.setattr(balance_job, "connection", lambda: _DummyConn())
    return committed


@pytest.mark.parametrize("error", [AuthError("DART 010"), DartUnavailable("DART 800")])
def test_run_stops_at_the_first_key_or_maintenance_error(monkeypatch, error):
    calls: list[int] = []

    def fake_fetch(client, api_key, corp_codes, year):
        calls.append(year)
        raise error

    _run_with(monkeypatch, fake_fetch)

    with pytest.raises(type(error)):
        balance_job.backfill_balance_sheets(start_year=2015)

    assert calls == [2015]


def test_run_counts_other_dart_errors_as_item_failures(monkeypatch):
    def fake_fetch(client, api_key, corp_codes, year):
        if year == 2015:
            raise DartError("DART 900: 정의되지 않은 오류")
        return [{**ROW, "bsns_year": str(year)}]

    monkeypatch.setattr(balance_job, "check_failure_rate", lambda failed, total: None)
    committed = _run_with(monkeypatch, fake_fetch)

    balance_job.backfill_balance_sheets(start_year=2015)

    assert 2015 not in committed and 2016 in committed
