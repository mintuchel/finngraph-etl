"""task: search_articles.

종목 뉴스를 네이버에서 검색해, 제목 필터를 통과한 새 기사를 news_candidates 에 넣는다. 유사 제목
제거·jev 판정·본문 크롤링은 뒤 task 가 그 행을 읽어 한다.

받은 종목을 매번 전부 검색하고, 검색 시각에서 lookback_days 전까지만 읽는다. 정시 수집은 고정값
(news_articles_collect 의 COLLECT_LOOKBACK_DAYS), 백필은 DAG param 이다. 런마다 기간이 겹치지만 이미
장부에 있는 기사는 넣지 않으므로 뒤 단계(jev·본문)는 새 기사만 본다. 정시 수집이 고정값보다 오래
멈췄던 구간은 백필(news_articles_backfill)로 채운다.

종목 하나가 트랜잭션 하나다. retry 때는 그 청크의 종목을 처음부터 다시 검색한다 — 앞선 시도가 넣은
기사는 장부에 있어 다시 들어가지 않는다.

제목 필터는 여기서 한다. "검색 종목이 제목에 나오는가" 를 보므로 어느 종목 검색에 걸렸는지 아는
곳에서 해야 하고, 장부는 기사당 한 행이라 검색 종목을 담지 않는다. 이미 장부에 있는 기사(끝났거나
진행 중이거나 탈락한 것)는 넣지 않는다.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pipelines.common.clients.http import HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.news.extractors.search_collector import (
    NAVER_PER_SECOND,
    NewsSearchBlocked,
    NewsSearchError,
    StockQuery,
    article_from_hit,
    build_search_queries,
    collection_cutoff,
    fetch_query_hits,
    validate_search_settings,
)
from pipelines.news.repositories.news_candidates import insert_candidates, remove_known_by_url
from pipelines.news.repositories.search_queries import select_active_keywords
from pipelines.news.transformers.filters.duplicate_filter import remove_duplicate_by_url
from pipelines.news.transformers.filters.title_filter import filter_titles
from pipelines.stocks.repositories.stocks import select_names_by_id

logger = get_logger(__name__)


def search_articles(
    stock_ids: list[int],
    lookback_days: int,
    max_pages: int | None = None,
) -> dict[str, Any]:
    """stock_ids 를 검색해 새 후보 기사를 넣는다.

    max_pages 가 None 이면 NEWS_SEARCH_MAX_PAGES 이고, 키워드는 search_queries 의 활성 행이다.
    반환값의 stock_ids 는 이번 시도가 검색을 끝낸 종목, collected 는 새로 넣은 후보 수다.
    종목 하나의 실패는 건너뛰고 끝에서 실패율로 판정한다(다음 런이 같은 기간을 다시 읽는다).
    차단(429)이면 남은 종목을 부르지 않고 올린다. 앞 종목의 후보는 이미 커밋돼 있다.
    키·권한 오류(401·403)와 주소 변경(404)은 NonRetryableError 로 그대로 올라간다."""
    started_at = datetime.now(SEOUL_TIMEZONE)
    if not stock_ids:
        return {"stock_ids": [], "collected": 0}

    validate_search_settings()
    with connection() as conn:
        names = select_names_by_id(conn, list(stock_ids))
        keywords = select_active_keywords(conn)
    if not keywords:
        raise RuntimeError(
            "search_queries 에 활성 검색 키워드가 없다 — 행을 넣거나 is_active 를 켠다"
        )
    queries = [StockQuery(stock_id, names[stock_id]) for stock_id in sorted(names)]
    cutoff = collection_cutoff(started_at, lookback_days)
    logger.info(
        "[search_articles] 대상 종목 %d개, 키워드 %d개, %s 이후 기사",
        len(queries),
        len(keywords),
        cutoff.isoformat(timespec="minutes"),
    )

    done: list[int] = []
    failed: list[int] = []
    collected = 0
    with HttpClient(per_second=NAVER_PER_SECOND) as client:
        for index, query in enumerate(queries):
            try:
                articles = _search_stock(client, query, keywords, cutoff, max_pages)
            except NewsSearchBlocked:
                logger.error(
                    "네이버 검색 차단 — 남은 종목 %d개 건너뜀 (stock_id=%s), 검색 완료 %d종목",
                    len(queries) - index,
                    query.stock_id,
                    len(done),
                )
                raise
            except NewsSearchError as exc:
                failed.append(query.stock_id)
                logger.warning(
                    "종목 검색 실패(건너뜀): %s (stock_id=%s): %s", query.name, query.stock_id, exc
                )
                continue

            titled, _ = filter_titles(articles)
            unique, _ = remove_duplicate_by_url(titled)
            with connection() as conn:
                fresh = remove_known_by_url(conn, unique)
                inserted = insert_candidates(conn, fresh)
            done.append(query.stock_id)
            collected += inserted
            logger.info(
                "[search_articles] %d/%d %s: 응답 %d → 제목 필터 %d → 새 후보 %d",
                index + 1,
                len(queries),
                query.name,
                len(articles),
                len(titled),
                inserted,
            )
    logger.info(
        "[search_articles] 검색 완료 %d종목 / 실패 %d종목, 새 후보 %d건",
        len(done),
        len(failed),
        collected,
    )
    check_failure_rate(len(failed), len(queries))
    return {"stock_ids": done, "collected": collected}


def _search_stock(
    client: HttpClient,
    query: StockQuery,
    keywords: list[str],
    cutoff: datetime,
    max_pages: int | None,
) -> list[dict[str, Any]]:
    """종목 하나를 키워드마다 검색해 정제한 기사를 돌려준다.

    제목이 비었거나 발행 시각을 읽을 수 없는 응답은 버린다(article_from_hit)."""
    articles: list[dict[str, Any]] = []
    for search_query in build_search_queries(query, keywords):
        for raw in fetch_query_hits(client, search_query, cutoff, max_pages):
            article = article_from_hit(raw, query)
            if article is not None:
                articles.append(article)
    return articles
