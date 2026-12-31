"""네이버 뉴스 검색 API.

종목마다 search_queries 의 키워드 수만큼 '종목명,키워드' 로 최신순으로 읽고, 호출자가 준 cutoff
보다 오래된 기사가 나오면 멈춘다. 검색어별로 어디까지 읽었는지는 기억하지 않는다 — 기간이 겹쳐도
이미 본 기사는 search_articles 가 news_candidates 로 걸러 낸다.

검색 task(search_articles)는 fetch_query_hits(응답 원문) → article_from_hit(정제) 로 읽고, 제목
필터를 통과한 기사를 news_candidates 에 넣는다.
"""

from __future__ import annotations

from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from pipelines.common.clients.http import Blocked, HttpClient, HttpError, endpoint_must_exist
from pipelines.common.config import get_settings
from pipelines.common.failures import AuthError, ConfigError
from pipelines.common.logging import get_logger
from pipelines.news.cleaning.text import get_printable_text
from pipelines.news.utils.article_fields import parse_pub_date

logger = get_logger(__name__)

NAVER_SEARCH_URL = "https://openapi.naver.com/v1/search/news"
SEARCH_DISPLAY = 100
MAX_START = 1000
SEARCH_SORT = "date"
NAVER_PER_SECOND = 2.0


@dataclass(frozen=True)
class StockQuery:
    """검색할 종목. name 이 검색어(종목명,키워드)의 종목명이다."""

    stock_id: int
    name: str


class NewsSearchError(RuntimeError):
    """네이버 검색 API 요청·응답 파싱 실패."""


class NewsSearchBlocked(NewsSearchError):
    """재시도 뒤에도 429 — 호출이 너무 잦거나 한도를 넘었다. 남은 종목을 더 두드려도 같은 답이다."""


def validate_search_settings() -> None:
    settings = get_settings()
    if (
        not settings.naver_client_id.get_secret_value()
        or not settings.naver_client_secret.get_secret_value()
    ):
        raise ConfigError("NAVER_CLIENT_ID / NAVER_CLIENT_SECRET 이 비어 있다")


def search_headers() -> dict[str, str]:
    settings = get_settings()
    return {
        "X-Naver-Client-Id": settings.naver_client_id.get_secret_value(),
        "X-Naver-Client-Secret": settings.naver_client_secret.get_secret_value(),
    }


def has_pub_date(item: dict[str, Any]) -> bool:
    try:
        parse_pub_date(item.get("pubDate", ""))
    except ValueError:
        return False
    return True


def fetch_search_news_page(client: HttpClient, keyword: str, start: int) -> list[dict[str, Any]]:
    params = {"query": keyword, "display": SEARCH_DISPLAY, "start": start, "sort": SEARCH_SORT}
    try:
        with endpoint_must_exist("pipelines/news/extractors/search_collector.py"):
            payload = client.get_json(NAVER_SEARCH_URL, params=params, headers=search_headers())
    except Blocked as exc:
        if exc.status == 403:
            raise AuthError(
                f"{exc} — 네이버 애플리케이션에 검색 API 사용 권한이 없다."
                " 개발자 센터의 API 설정과 NAVER_CLIENT_ID 를 확인한다"
            ) from exc
        raise NewsSearchBlocked(f"차단 (keyword={keyword}, start={start}): {exc}") from exc
    except HttpError as exc:
        raise NewsSearchError(f"요청 실패 (keyword={keyword}, start={start}): {exc}") from exc
    except ValueError as exc:
        raise NewsSearchError(f"응답 JSON 파싱 실패 (keyword={keyword}, start={start})") from exc
    items = payload.get("items", []) if isinstance(payload, dict) else []
    return items if isinstance(items, list) else []


def iter_raw_pages(
    client: HttpClient, keyword: str, max_pages: int | None = None
) -> Iterator[tuple[int, list[Any]]]:
    """키워드 하나의 응답 페이지를 (start, 응답 item 목록) 으로 읽는다. item 은 응답 그대로다."""
    if not keyword or not keyword.strip():
        return
    max_pages = get_settings().search_max_pages if max_pages is None else max_pages
    for page_no in range(max_pages):
        start = 1 + page_no * SEARCH_DISPLAY
        if start > MAX_START:
            break
        raw_items = fetch_search_news_page(client, keyword, start)
        if not raw_items:
            break
        yield start, raw_items
        if len(raw_items) < SEARCH_DISPLAY:
            break


def fetch_query_hits(
    client: HttpClient, search_query: str, cutoff: datetime, max_pages: int | None = None
) -> list[dict[str, Any]]:
    """검색어 하나를 최신순으로 읽어 cutoff 이후 응답 item 을 원문 그대로 돌려준다.

    정제는 article_from_hit 이 한다. cutoff 보다 오래된 기사는 버리고, 페이지의 마지막 기사가
    그렇게 오래됐으면 멈춘다. 발행 시각을 읽을 수 없는 item 은 남기되(article_from_hit 이 버린다)
    중단 판정에는 넣지 않는다. link 가 없는 item 은 버린다.
    """
    max_pages = get_settings().search_max_pages if max_pages is None else max_pages
    hits: list[dict[str, Any]] = []
    pages, last_is_old, last_page_full = 0, False, False
    for _, raw_items in iter_raw_pages(client, search_query, max_pages):
        pages += 1
        last_page_full = len(raw_items) >= SEARCH_DISPLAY
        last_is_old = False
        for raw in raw_items:
            if not isinstance(raw, dict):
                continue
            link = raw.get("link")
            if not isinstance(link, str) or not link.strip():
                continue
            pub_date = raw.get("pubDate")
            try:
                published_at = parse_pub_date(pub_date.strip() if isinstance(pub_date, str) else "")
            except ValueError:
                hits.append(raw)
                continue
            last_is_old = published_at < cutoff
            if not last_is_old:
                hits.append(raw)
        if last_is_old:
            break
    if pages >= max_pages and last_page_full and not last_is_old:
        logger.warning(
            "검색어 '%s': 페이지 상한 %d에 걸려 %s 까지 읽지 못했다",
            search_query,
            max_pages,
            cutoff.isoformat(timespec="minutes"),
        )
    return hits


def article_from_hit(raw: dict[str, Any], query: StockQuery) -> dict[str, Any] | None:
    """네이버 응답 item 하나를 필터 단계가 읽는 기사 dict 로 바꾼다.

    제목을 정제하고 검색 종목(`_query_stock`)을 붙인다. 문자열이 아닌 값은 빈 값으로 본다. 정제한
    제목이 비었거나 link 가 없거나 발행 시각을 읽을 수 없으면 None — 발행 시각을 모르는 기사는
    쓰지 않는다."""
    link = _text(raw.get("link")).strip()
    item = {
        "title": get_printable_text(_text(raw.get("title"))),
        "link": link,
        "originallink": _text(raw.get("originallink")).strip() or link,
        "pubDate": _text(raw.get("pubDate")).strip(),
        "_query_stock": {"stock_id": query.stock_id, "name": query.name},
    }
    if not item["title"] or not item["link"] or not has_pub_date(item):
        return None
    return item


def _text(value: Any) -> str:
    """응답 값을 문자열로. 문자열이 아니면 빈 값 — NUL 은 text 컬럼에 못 넣어 지운다."""
    if not isinstance(value, str):
        return ""
    return value.replace("\x00", "")


def build_search_queries(query: StockQuery, keywords: list[str]) -> list[str]:
    """검색어 = '종목명,키워드'. 종목명은 stocks.name, 키워드는 search_queries(또는 백필 param)."""
    return [f"{query.name},{keyword}" for keyword in keywords]


def collection_cutoff(run_started_at: datetime, lookback_days: int) -> datetime:
    """이 시각보다 오래된 기사는 읽지 않는다 — 검색 시각에서 lookback_days 전.

    달력 날짜가 아니라 시각 기준이라 1 이면 "오늘 0시부터" 가 아니라 최근 24시간이다."""
    return run_started_at - timedelta(days=lookback_days)
