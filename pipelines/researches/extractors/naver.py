"""네이버 증권 리서치 API.

- 목록: itemCodes 를 주면 그 종목, 빼면 전 종목 리서치가 writeDate 최신순으로 온다.
  size 최대 50. itemCodes 에 종목을 여러 개 넣으면 에러가 나므로 종목당 한 번 부른다.
- 상세: 목록에 없는 attachUrl·attachName·prevGoalPrice·priceAtWriteDate 를 더 준다.
"""

from __future__ import annotations

from pipelines.common.clients.http import HttpClient, endpoint_must_exist

LIST_URL = "https://stock.naver.com/api/stockSecurity/researches/v2/company"
DETAIL_URL = LIST_URL + "/{nid}"
PAGE_SIZE = 50


def fetch_stock_researches(client: HttpClient, ticker: str) -> list[dict]:
    """종목의 최신 리서치 50건(첫 페이지만)."""
    page = client.get_json(LIST_URL, {"index": "0", "size": str(PAGE_SIZE), "itemCodes": ticker})
    return page["items"]


def fetch_recent_researches(client: HttpClient, index: int) -> tuple[list[dict], bool]:
    """전 종목 리서치 피드의 index 번째 페이지(50건)와 다음 페이지 유무."""
    with endpoint_must_exist("pipelines/researches/extractors/naver.py"):
        page = client.get_json(LIST_URL, {"index": str(index), "size": str(PAGE_SIZE)})
    return page["items"], bool(page.get("hasNext"))


def fetch_research(client: HttpClient, nid: int) -> dict:
    return client.get_json(DETAIL_URL.format(nid=nid))
