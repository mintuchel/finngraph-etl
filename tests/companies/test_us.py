from __future__ import annotations

import json
from pathlib import Path

from pipelines.companies.repositories.companies import upsert_us_companies
from pipelines.companies.transformers.us import to_us_company
from pipelines.stocks.models import UsStock
from pipelines.stocks.repositories.stocks import upsert_us_stocks

FIXTURES = Path(__file__).parents[1] / "fixtures" / "naver"
OVERVIEW = json.loads((FIXTURES / "us_overview_NVDA.json").read_text())
NVDA = UsStock(ticker="NVDA", name="엔비디아", exchange="NASDAQ", reuters_code="NVDA.O")


def test_to_us_company_maps_fields():
    c = to_us_company(OVERVIEW, "NASDAQ", "NVDA")

    assert (c.ticker, c.exchange, c.name) == ("NVDA", "NASDAQ", "엔비디아")
    assert c.image_url == "https://static.toss.im/png-icons/securities/icn-sec-fill-NVDA.png"
    assert "<br>" not in c.description
    assert c.description.startswith("이 회사는 인공지능(AI) 인프라 업체로")
    assert "\n\n사업부문은" not in c.description
    assert "구성된다.\n\nCompute & Networking" in c.description


def test_to_us_company_without_summary():
    c = to_us_company({"companyName": "테스트", "summary": None}, "NASDAQ", "NVDA")
    assert c.description is None
    assert (
        to_us_company(
            {"companyName": "테스트", "summary": "<br> <br>"}, "NASDAQ", "NVDA"
        ).description
        is None
    )


def test_upsert_us_companies_links_stock_and_updates(db_conn):
    upsert_us_stocks(db_conn, [NVDA])
    company = to_us_company(OVERVIEW, "NASDAQ", "NVDA")

    count_sql = "SELECT count(*) FROM companies"
    before = db_conn.execute(count_sql).fetchone()[0]
    upsert_us_companies(db_conn, [to_us_company(OVERVIEW, "NYSE", "ZZZZ")])
    assert db_conn.execute(count_sql).fetchone()[0] == before

    upsert_us_companies(db_conn, [company])
    upsert_us_companies(db_conn, [company])
    rows = db_conn.execute(
        """SELECT c.name, c.corp_code, c.country, c.image_url, s.ticker
             FROM companies AS c JOIN stocks AS s ON s.id = c.stock_id
            WHERE s.exchange = 'NASDAQ' AND s.ticker = 'NVDA'"""
    ).fetchall()
    assert rows == [("엔비디아", None, "US", company.image_url, "NVDA")]
