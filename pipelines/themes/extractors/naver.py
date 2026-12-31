"""네이버 테마 (stock.naver.com JSON API).

finance.naver.com의 EUC-KR HTML 테이블이 stock.naver.com(Next.js)으로 리다이렉트되면서
JSON API로 전환했다.

- 테마 목록: rankings/v2/domestic/themes — 커서 기반 페이지네이션. 응답의 `cursor`는 마지막
  아이템 code의 base64이고 `hasNext`가 False가 될 때까지 같은 파라미터에 `cursor`만 붙여
  다시 호출하면 전체 테마를 순회한다(size 최대 100).
- 테마 설명: domestic/market/theme/{code}/info의 `categoryInfo`.
- 테마 종목·편입 이유: domestic/market/theme/{code}/stocklist — 커서 기반이다. 응답은
  `{hasNext, items, cursor}`이고 `hasNext`가 False가 될 때까지 같은 파라미터에 `cursor`만 붙여
  다시 호출한다(size 최대 100). 시장 구분 없이 코스피·코스닥 종목이 함께 나오며(`marketType`
  파라미터는 보내지 않는다) 종목은 `itemCode`·`itemName`, 편입 이유는 `sectorDescription`이다.
  2026-10-28 이전의 `marketType=ALL&startIdx&pageSize` 형식은 400을 낸다.

종목 상세(stocks/extractors/naver.py)와 같은 호스트라 기본 UA 만으로 응답한다(2026-10-07 확인).
"""

from __future__ import annotations

from typing import Any

from pipelines.common.clients.http import HttpClient, endpoint_must_exist

BASE_URL = "https://stock.naver.com/api"

THEME_LIST_SORT = "changeRate"
THEME_LIST_PAGE_SIZE = 100
STOCK_LIST_SORT = "tradingValue"
STOCK_LIST_PAGE_SIZE = 100


def fetch_theme_list(client: HttpClient) -> list[dict[str, Any]]:
    url = f"{BASE_URL}/stockSecurity/rankings/v2/domestic/themes"
    params: dict[str, Any] = {
        "sortType": THEME_LIST_SORT,
        "size": THEME_LIST_PAGE_SIZE,
        "period": "daily",
    }
    items: list[dict[str, Any]] = []
    cursor: str | None = None
    while True:
        with endpoint_must_exist("pipelines/themes/extractors/naver.py"):
            page = client.get_json(url, {**params, "cursor": cursor} if cursor else params)
        batch = page.get("items") or []
        items.extend(batch)
        cursor = page.get("cursor")
        if not page.get("hasNext") or not cursor or not batch:
            return items


def fetch_theme_info(client: HttpClient, code: int) -> dict[str, Any]:
    return client.get_json(f"{BASE_URL}/domestic/market/theme/{code}/info", {"marketType": "ALL"})


def fetch_theme_stocks(client: HttpClient, code: int) -> list[dict[str, Any]]:
    """테마 편입 종목 전체. 커서를 따라 모든 페이지를 이어 붙인 항목 목록을 돌려준다."""
    url = f"{BASE_URL}/domestic/market/theme/{code}/stocklist"
    params: dict[str, Any] = {
        "sortType": STOCK_LIST_SORT,
        "sortDirection": "desc",
        "size": STOCK_LIST_PAGE_SIZE,
    }
    rows: list[dict[str, Any]] = []
    cursor: str | None = None
    while True:
        page = client.get_json(url, {**params, "cursor": cursor} if cursor else params)
        batch = page.get("items") or []
        rows.extend(batch)
        cursor = page.get("cursor")
        if not page.get("hasNext") or not cursor or not batch:
            return rows
