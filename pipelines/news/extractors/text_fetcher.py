from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any
from urllib.parse import urlparse

from pipelines.common.clients.http import HttpClient, HttpError, NotFound
from pipelines.common.config import get_settings
from pipelines.common.failures import AuthError
from pipelines.common.logging import get_logger
from pipelines.news.cleaning.body import clean_article_body
from pipelines.news.cleaning.text import get_printable_text
from pipelines.news.cleaning.title import restore_truncated_title
from pipelines.news.extractors.article_html import ArticlePage, parse_article_page
from pipelines.news.utils.body_quality import assess_body

logger = get_logger(__name__)

ANCHOR_HOST = "n.news.naver.com"


def is_anchor_link(url: str) -> bool:
    if not url:
        return False

    anchor_host = ANCHOR_HOST

    try:
        parsed = urlparse(url)
        host = parsed.netloc.lower()

        return host == anchor_host or host.endswith(f".{anchor_host}")

    except Exception:
        return False


_thread_local = threading.local()
_FETCH_PER_SECOND = 5.0


def _get_client() -> HttpClient:
    client = getattr(_thread_local, "client", None)
    if client is None:
        client = HttpClient(per_second=_FETCH_PER_SECOND)
        _thread_local.client = client
    return client


class FetchOutage(Exception):
    """기사가 아니라 받는 쪽의 문제로 페이지를 받지 못했다.

    재시도 뒤에도 남은 408·429·5xx·타임아웃·연결 끊김, 그리고 401·403·451 이다. 삭제된 기사
    (404·410)는 여기에 넣지 않는다. 다시 받아도 없는 기사다.
    """


def fetch_article_page(url: str) -> ArticlePage:
    """url 의 기사 페이지. 삭제됐거나 읽을 수 없으면 빈 페이지, 장애로 못 받았으면 FetchOutage."""
    if not url:
        return ArticlePage()

    try:
        return parse_article_page(_get_client().get_text(url))

    except NotFound as e:
        logger.debug(f"삭제된 기사: {url} / {e}")
        return ArticlePage()

    except (HttpError, AuthError) as e:
        logger.debug(f"요청 실패: {url} / {e}")
        raise FetchOutage(str(e)) from None

    except Exception as e:
        logger.debug(f"추출 실패: {url} / {type(e).__name__}: {e}")
        return ArticlePage()


def _fetch_item_body(item: dict[str, Any]) -> dict[str, Any]:
    """기사 하나의 본문을 채운다. 워커 스레드에서 실행되며 item 을 제자리 수정해 돌려준다."""

    rejected_reasons: list[str] = []

    urls = [url for url in [item.get("link", ""), item.get("originallink", "")] if url]

    text = ""
    body_source_url = ""
    outage = False

    for url in dict.fromkeys(urls):
        try:
            page = fetch_article_page(url)
        except FetchOutage:
            outage = True
            continue

        if page.title:
            item["title"] = restore_truncated_title(item.get("title", ""), page.title)

        candidate_text = clean_article_body(
            page.text, article_title=get_printable_text(item.get("title", ""))
        )

        reason = assess_body(candidate_text) if candidate_text else ""
        if candidate_text and not reason:
            text = candidate_text
            body_source_url = url
            item["_author"] = page.author
            item["_publisher"] = page.publisher
            break
        if reason:
            rejected_reasons.append(reason)

    item["_text"] = text
    item["_body_rejected"] = "" if text else (rejected_reasons[-1] if rejected_reasons else "")
    item["_fetch_outage"] = outage and not text

    title = get_printable_text(item.get("title", ""))

    if text:
        body_source_label = "대상" if is_anchor_link(body_source_url) else body_source_url
        logger.debug(f"추출 성공: {title} / {len(text)}자 / source={body_source_label}")
    elif item["_fetch_outage"]:
        logger.debug(f"요청 장애: {title}")
    elif item["_body_rejected"]:
        logger.debug(f"본문 거름: {title} / {item['_body_rejected']}")
    else:
        logger.debug(f"추출 실패: {title}")

    return item


def fetch_article_body(items: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """기사 본문을 스레드풀로 동시에 수집한다. 입력 순서를 그대로 유지해 돌려준다.

    기사 간 REQUEST_DELAY 대기는 걸지 않는다 — 대상이 여러 언론사 페이지라 단일 호스트
    rate limit 이 없고, 동시 요청 수(NEWS_BODY_FETCH_WORKERS)가 상한 역할을 한다.
    """

    if not items:
        return []

    workers = max(1, min(get_settings().body_fetch_workers, len(items)))

    with ThreadPoolExecutor(max_workers=workers, thread_name_prefix="news-body") as executor:
        return list(executor.map(_fetch_item_body, items))
