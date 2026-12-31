from __future__ import annotations

from pathlib import Path

import pytest

from pipelines.common.failures import AuthError, NonRetryableError, QuotaExceeded
from pipelines.companies.extractors.dart import (
    DartError,
    DartUnavailable,
    fetch_corp_code_zip,
    parse_multi_accounts_payload,
)
from pipelines.companies.models import CompanyTarget, DartCorp
from pipelines.companies.repositories.companies import (
    link_stocks,
    select_company_targets,
    upsert_companies,
)
from pipelines.companies.transformers.dart import parse_balance_sheets, parse_corp_codes
from pipelines.stocks.models import MasterStock
from pipelines.stocks.repositories.stocks import upsert_stocks

FIXTURE = Path(__file__).parents[1] / "fixtures" / "dart" / "corp_codes_sample.zip"


def test_parse_corp_codes_blank_stock_code_is_none():
    corps = parse_corp_codes(FIXTURE.read_bytes())

    assert corps == [
        DartCorp("00126380", "삼성전자", "005930"),
        DartCorp("00258801", "카카오", "035720"),
        DartCorp("00918444", "카카오", None),
    ]


def test_link_by_stock_code_not_name(db_conn):
    upsert_stocks(db_conn, [MasterStock("035720", "KR7035720002", "카카오", "KOSPI")])
    corps = [c for c in parse_corp_codes(FIXTURE.read_bytes()) if c.stock_code == "035720"]

    upsert_companies(db_conn, corps)
    link_stocks(db_conn, corps)
    upsert_companies(db_conn, corps)
    link_stocks(db_conn, corps)

    targets = select_company_targets(db_conn, ["035720"])
    assert len(targets) == 1
    assert targets[0].ticker == "035720" and targets[0].corp_code == "00258801"
    assert isinstance(targets[0], CompanyTarget)
    count = db_conn.execute(
        "SELECT count(*) FROM companies WHERE corp_code = '00258801'"
    ).fetchone()[0]
    assert count == 1


def test_upsert_companies_fills_image_url_on_existing_rows(db_conn):
    corps = [c for c in parse_corp_codes(FIXTURE.read_bytes()) if c.stock_code == "035720"]
    upsert_companies(db_conn, corps)
    db_conn.execute("UPDATE companies SET image_url = NULL WHERE corp_code = '00258801'")

    upsert_companies(db_conn, corps)

    image_url = db_conn.execute(
        "SELECT image_url FROM companies WHERE corp_code = '00258801'"
    ).fetchone()[0]
    assert image_url == "https://static.toss.im/png-icons/securities/icn-sec-fill-035720.png"


def test_company_targets_default_to_index_members_only(db_conn):
    """tickers 를 비우면 KRX300·KOSDAQ150 에 연결된 회사만. 지정하면 편입과 무관."""
    upsert_stocks(db_conn, [MasterStock("035720", "KR7035720002", "카카오", "KOSPI")])
    corps = [c for c in parse_corp_codes(FIXTURE.read_bytes()) if c.stock_code == "035720"]
    upsert_companies(db_conn, corps)
    link_stocks(db_conn, corps)

    assert "035720" not in {t.ticker for t in select_company_targets(db_conn)}
    assert [t.ticker for t in select_company_targets(db_conn, ["035720"])] == ["035720"]

    upsert_stocks(
        db_conn, [MasterStock("035720", "KR7035720002", "카카오", "KOSPI", is_krx300=True)]
    )
    assert "035720" in {t.ticker for t in select_company_targets(db_conn)}


def _acc(corp: str, fs_div: str, name: str, amount: str) -> dict:
    return {
        "corp_code": corp,
        "fs_div": fs_div,
        "sj_div": "BS",
        "account_nm": name,
        "thstrm_amount": amount,
    }


def test_no_data_status_is_empty():
    payload = {"status": "013", "message": "조회된 데이타가 없습니다."}
    assert parse_multi_accounts_payload(payload) == []


@pytest.mark.parametrize("status", ["014", "900", "999"])
def test_unclassified_status_is_an_item_failure(status):
    with pytest.raises(DartError) as info:
        parse_multi_accounts_payload({"status": status, "message": "오류"})

    assert not isinstance(info.value, NonRetryableError)
    assert status in str(info.value)


@pytest.mark.parametrize("status", ["010", "011", "012", "901"])
def test_key_status_is_auth_error(status):
    with pytest.raises(AuthError, match=status):
        parse_multi_accounts_payload({"status": status, "message": "등록되지 않은 키입니다."})


def test_daily_limit_status_fails_without_retry():
    with pytest.raises(QuotaExceeded, match="020") as info:
        parse_multi_accounts_payload({"status": "020", "message": "요청 제한을 초과하였습니다."})

    assert isinstance(info.value, NonRetryableError)


@pytest.mark.parametrize("status", ["021", "100", "101"])
def test_bad_request_status_fails_without_retry(status):
    with pytest.raises(NonRetryableError, match=status) as info:
        parse_multi_accounts_payload({"status": status, "message": "부적절한 값"})

    assert not isinstance(info.value, (AuthError, QuotaExceeded))


def test_maintenance_status_stops_the_job_but_is_retried():
    with pytest.raises(DartUnavailable, match="800") as info:
        parse_multi_accounts_payload({"status": "800", "message": "시스템 점검"})

    assert not isinstance(info.value, (DartError, NonRetryableError))


class _BytesClient:
    def __init__(self, body: bytes):
        self._body = body

    def get_bytes(self, url, params=None, headers=None):
        return self._body


def _error_xml(status: str) -> bytes:
    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        f"<result><status>{status}</status><message>오류</message></result>"
    ).encode()


def test_corp_code_zip_is_returned_as_is():
    body = FIXTURE.read_bytes()

    assert fetch_corp_code_zip(_BytesClient(body), "key") == body


@pytest.mark.parametrize(
    ("status", "expected"),
    [("010", AuthError), ("020", QuotaExceeded), ("800", DartUnavailable), ("900", DartError)],
)
def test_corp_code_error_body_is_read_by_status(status, expected):
    with pytest.raises(expected, match=status):
        fetch_corp_code_zip(_BytesClient(_error_xml(status)), "key")


def test_corp_code_unknown_body_is_left_to_the_parser():
    assert fetch_corp_code_zip(_BytesClient(b"<html>gateway</html>"), "key") == (
        b"<html>gateway</html>"
    )


def test_balance_sheet_prefers_consolidated():
    rows = [
        _acc("A", "CFS", "자산총계", "566,942,110,000,000"),
        _acc("A", "CFS", "부채총계", "130,621,773,000,000"),
        _acc("A", "CFS", "자본총계", "436,320,337,000,000"),
        _acc("A", "OFS", "자산총계", "1"),
        _acc("B", "OFS", "자산총계", "300"),
        _acc("B", "OFS", "부채총계", "-"),
        _acc("B", "OFS", "자본총계", "-50"),
        {
            "corp_code": "B",
            "fs_div": "OFS",
            "sj_div": "IS",
            "account_nm": "매출액",
            "thstrm_amount": "9",
        },
    ]

    sheets = {s.corp_code: s for s in parse_balance_sheets(rows, 2025)}

    assert sheets["A"].total_assets == 566_942_110_000_000
    assert sheets["A"].total_liabilities == 130_621_773_000_000
    assert sheets["B"].total_assets == 300
    assert sheets["B"].total_liabilities is None
    assert sheets["B"].total_equity == -50
    assert sheets["A"].fiscal_year == 2025
