from __future__ import annotations

import json
from pathlib import Path

import pytest

from pipelines.companies.transformers.profiles import to_description

FIXTURES = Path(__file__).parents[1] / "fixtures"


def test_description_joins_three_comments():
    detail = json.loads((FIXTURES / "naver" / "detail_005930.json").read_text())

    description = to_description(detail)

    assert description.count("\n") == 2
    assert description.startswith("동사는 1969년 설립된")


def test_description_skips_blank_comments():
    assert to_description({"comment1": "첫 줄", "comment2": " ", "comment3": None}) == "첫 줄"
    assert to_description({"comment1": None, "comment2": "", "comment3": None}) is None


class _DummyConn:
    def __enter__(self):
        return None

    def __exit__(self, *exc_info):
        return False


def test_run_commits_each_company_before_blocked(monkeypatch):
    import pipelines.companies.jobs.collect_descriptions as desc_job
    from pipelines.common.clients.http import Blocked
    from pipelines.companies.models import CompanyTarget

    detail = json.loads((FIXTURES / "naver" / "detail_005930.json").read_text())

    def fake_fetch_detail(client, ticker):
        if ticker == "035420":
            raise Blocked("403 /detail")
        return detail

    loaded: list = []
    monkeypatch.setattr(desc_job, "fetch_detail", fake_fetch_detail)
    monkeypatch.setattr(
        desc_job,
        "select_company_targets",
        lambda conn, tickers: [
            CompanyTarget(company_id=1, ticker="005930", corp_code="00126380"),
            CompanyTarget(company_id=2, ticker="035420", corp_code="00266961"),
        ],
    )
    monkeypatch.setattr(desc_job, "update_descriptions", lambda conn, rows: loaded.extend(rows))
    monkeypatch.setattr(desc_job, "connection", lambda: _DummyConn())

    with pytest.raises(Blocked):
        desc_job.collect_descriptions()

    assert [cid for cid, _ in loaded] == [1]
