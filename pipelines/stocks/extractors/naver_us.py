"""네이버 해외주식(미국) API.

종목별 API 의 키는 reutersCode(NVDA.O, TSM, ORCL.K …)다. 거래소만으로 접미사를 유도할 수 없어
(NYSE 는 접미사 없음과 .K 가 섞인다) DB 에 두지 않고, 종목별 잡이 목록 API 두 개를 다시 받아 얻는다.
"""

from __future__ import annotations

from pipelines.common.clients.http import HttpClient, NotFound
from pipelines.common.failures import EndpointGone

MARKET_URL = "https://api.stock.naver.com/stock/exchange/{exchange}/marketValue"
POPULAR_URL = "https://stock.naver.com/api/stockSecurity/aggregate/foreignPopularStock"
BASIC_URL = "https://api.stock.naver.com/stock/{reuters_code}/basic"
OVERVIEW_URL = "https://stock.naver.com/api/securityService/stock/overview"
QUOTES_URL = "https://stock.naver.com/api/polling/worldstock/stock"
ANNUAL_RATIOS_URL = "https://stock.naver.com/api/securityService/stock/finance/ratios/annual"

MARKET_EXCHANGES = ("NASDAQ",)
MARKET_PAGE_SIZE = 100
POPULAR_SIZE = 100
ISIN_BATCH_SIZE = 50

STOCK_EXCHANGES = frozenset({"NASDAQ", "NYSE"})
STOCK_END_TYPE = "stock"


def _gone(exc: NotFound) -> EndpointGone:
    """목록 API 의 404 는 종목이 없는 게 아니라 주소가 바뀐 것이다. 재시도 없이 실패시킨다."""
    return EndpointGone(f"{exc} — 네이버가 목록 API 주소를 바꿨다. naver_us.py 의 URL 을 고친다")


def _is_stock(end_type: str, exchange: str) -> bool:
    return end_type == STOCK_END_TYPE and exchange in STOCK_EXCHANGES


def fetch_market_top(client: HttpClient, exchange: str, size: int = MARKET_PAGE_SIZE) -> list[dict]:
    """거래소의 시가총액 상위 size 종목 중 NASDAQ·NYSE 주식.
    거래소는 stockExchangeType.name 으로 본다."""
    try:
        rows = client.get_json(
            MARKET_URL.format(exchange=exchange), {"page": "1", "pageSize": str(size)}
        )["stocks"]
    except NotFound as exc:
        raise _gone(exc) from exc
    return [r for r in rows if _is_stock(r["stockEndType"], r["stockExchangeType"]["name"])]


def fetch_popular(client: HttpClient, size: int = POPULAR_SIZE) -> list[dict]:
    """인기 종목 size 개의 items 중 NASDAQ·NYSE 주식. 거래소는 price.exchangeCode 로 본다."""
    try:
        items = client.get_json(POPULAR_URL, {"size": str(size)})["items"]
    except NotFound as exc:
        raise _gone(exc) from exc
    return [i for i in items if _is_stock(i["price"]["stockEndType"], i["price"]["exchangeCode"])]


def fetch_basic(client: HttpClient, reuters_code: str) -> dict:
    return client.get_json(BASIC_URL.format(reuters_code=reuters_code))


def fetch_overview(client: HttpClient, reuters_code: str) -> dict:
    return client.get_json(OVERVIEW_URL, {"reutersCode": reuters_code})


def fetch_isins(client: HttpClient, reuters_codes: list[str]) -> dict[str, str]:
    """reutersCode → ISIN. 해외 폴링 시세에만 있다. 값이 없는 종목은 빠진다."""
    isins: dict[str, str] = {}
    for start in range(0, len(reuters_codes), ISIN_BATCH_SIZE):
        batch = reuters_codes[start : start + ISIN_BATCH_SIZE]
        try:
            datas = client.get_json(QUOTES_URL, {"reutersCodes": ",".join(batch)})["datas"]
        except NotFound as exc:
            raise _gone(exc) from exc
        isins.update({d["reutersCode"]: d["isinCode"] for d in datas if d.get("isinCode")})
    return isins


def fetch_annual_ratios(client: HttpClient, reuters_code: str) -> dict:
    """연도별 투자지표(최근 3개 회계연도). 값마다 원래 통화(value)와 원화(krw)가 함께 온다."""
    return client.get_json(ANNUAL_RATIOS_URL, {"reutersCode": reuters_code})
