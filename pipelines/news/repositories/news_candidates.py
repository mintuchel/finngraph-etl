"""news_candidates 읽기·쓰기 — 수집 후보 기사 장부(기사별 단계와 탈락 사유).

수집 파이프라인의 네 task 가 이 테이블로 일을 넘긴다. 각 task 는 런이 아니라 행의 상태로 대상을
고른다 — 탈락하지 않았고(rejected_by NULL) 자기 단계가 비어 있는 행이다. 커밋은 호출자 몫이다.

    search_articles  insert_candidates           (collected_at)
    dedupe_articles  mark_deduped                (title_tokens, rejected_by=similar_title)
    judge_articles   mark_judged                 (judged_at, relevance, rejected_by=relevance)
    crawl_articles   mark_crawled·mark_rejected  (crawled_at, rejected_by=no_body)

행을 읽어 돌려주는 기사 dict 는 필터·저장 단계가 쓰는 키를 그대로 쓴다(title·link·originallink·
pubDate·`_title_stocks`·`_linked_stocks`). 장부의 행 id 는 `_candidate_id` 다.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from datetime import datetime
from email.utils import format_datetime
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from pipelines.news.utils.article_fields import article_url_hashes, parse_pub_date

SIMILAR_TITLE = "similar_title"
RELEVANCE = "relevance"
JUDGE_FAILED = "judge_failed"
NO_BODY = "no_body"
SAVE_FAILED = "save_failed"

SELECT_KNOWN_HASHES_SQL = """
SELECT link_hash, original_link_hash FROM news_candidates
 WHERE link_hash = ANY(%(hashes)s) OR original_link_hash = ANY(%(hashes)s)
"""

INSERT_SQL = """
INSERT INTO news_candidates (link, original_link, title, published_at, title_stocks)
VALUES (%(link)s, %(original_link)s, %(title)s, %(published_at)s, %(title_stocks)s)
ON CONFLICT (link_hash) DO NOTHING
"""

_ITEM_COLUMNS = "id, title, link, original_link, published_at, title_stocks, relevance"

SELECT_UNDEDUPED_SQL = f"""
SELECT {_ITEM_COLUMNS}
  FROM news_candidates
 WHERE rejected_by IS NULL AND crawled_at IS NULL AND title_tokens IS NULL
 ORDER BY id
"""

SELECT_TITLES_PUBLISHED_BETWEEN_SQL = """
SELECT title, published_at, title_tokens
  FROM news_candidates
 WHERE published_at >= %(since)s AND published_at <= %(until)s
   AND title_tokens IS NOT NULL AND rejected_by IS NULL
"""

UPDATE_DEDUPED_SQL = """
UPDATE news_candidates
   SET title_tokens = %(tokens)s, rejected_by = %(rejected_by)s
 WHERE id = %(id)s
"""

SELECT_UNFINISHED_IDS_SQL = """
SELECT id FROM news_candidates
 WHERE rejected_by IS NULL AND crawled_at IS NULL AND title_tokens IS NOT NULL
 ORDER BY id
"""

SELECT_UNJUDGED_SQL = f"""
SELECT {_ITEM_COLUMNS}
  FROM news_candidates
 WHERE id = ANY(%(ids)s) AND rejected_by IS NULL AND judged_at IS NULL
 ORDER BY id
"""

SELECT_UNCRAWLED_SQL = f"""
SELECT {_ITEM_COLUMNS}
  FROM news_candidates
 WHERE id = ANY(%(ids)s) AND rejected_by IS NULL
   AND judged_at IS NOT NULL AND crawled_at IS NULL
 ORDER BY id
"""

UPDATE_JUDGED_SQL = """
UPDATE news_candidates
   SET judged_at = now(), relevance = %(relevance)s, rejected_by = %(rejected_by)s
 WHERE id = %(id)s
"""

UPDATE_CRAWLED_SQL = "UPDATE news_candidates SET crawled_at = now() WHERE id = ANY(%(ids)s)"

UPDATE_REJECTED_SQL = "UPDATE news_candidates SET rejected_by = %(rejected_by)s WHERE id = %(id)s"


def remove_known_by_url(
    conn: psycopg.Connection, items: list[dict[str, Any]]
) -> list[dict[str, Any]]:
    """link 나 originallink 가 이미 장부에 있는 기사를 배치에서 뺀다. 배치당 쿼리 한 번이다.

    장부에 있으면 이미 처리했거나 처리 중인 기사다(탈락한 것 포함). URL 원문이 아니라 해시로
    비교한다 — 두 URL 의 해시가 장부의 link_hash·original_link_hash 어느 쪽과 같아도 같은 기사다."""
    hashes = sorted({h for item in items for h in article_url_hashes(item)})
    if not hashes:
        return list(items)
    rows = conn.execute(SELECT_KNOWN_HASHES_SQL, {"hashes": hashes}).fetchall()
    known = {h for row in rows for h in row if h}
    return [item for item in items if not set(article_url_hashes(item)) & known]


def insert_candidates(conn: psycopg.Connection, items: list[dict[str, Any]]) -> int:
    """제목 필터를 통과한 기사를 넣고 새 행 수를 돌려준다. link 해시가 이미 있으면 넣지 않는다.

    item 은 검색 응답을 정제한 기사 dict 다 — pubDate 는 읽을 수 있어야 하고(parse_pub_date),
    `_title_stocks` 는 제목 필터가 붙인 값이다."""
    inserted = 0
    with conn.cursor() as cur:
        for item in items:
            link = (item.get("link") or "").strip()
            original_link = (item.get("originallink") or "").strip()
            cur.execute(
                INSERT_SQL,
                {
                    "link": link,
                    "original_link": original_link or None,
                    "title": item["title"],
                    "published_at": parse_pub_date(item["pubDate"]),
                    "title_stocks": Jsonb(
                        [
                            {
                                "stock_id": int(stock["stock_id"]),
                                "name": stock["name"],
                                "surface": stock["surface"],
                            }
                            for stock in item.get("_title_stocks") or []
                        ]
                    ),
                },
            )
            inserted += cur.rowcount
    return inserted


def select_undeduped(conn: psycopg.Connection) -> list[dict[str, Any]]:
    """유사 제목 판정 전인 기사 전부(넣은 순서)."""
    return [_item(row) for row in conn.execute(SELECT_UNDEDUPED_SQL).fetchall()]


def select_titles_published_between(
    conn: psycopg.Connection, since: datetime, until: datetime
) -> list[tuple[str, datetime, list[str]]]:
    """since~until(양끝 포함)에 발행된, 유사 제목 판정을 거쳐 남은 기사의 (제목, 발행 시각, 토큰).

    제목 유사 중복 제거의 비교 대상이다. 탈락한 기사와 판정 전인 기사는 들지 않는다."""
    rows = conn.execute(
        SELECT_TITLES_PUBLISHED_BETWEEN_SQL, {"since": since, "until": until}
    ).fetchall()
    return [(title, published_at, tokens) for title, published_at, tokens in rows]


def mark_deduped(
    conn: psycopg.Connection,
    kept: Mapping[int, Sequence[str]],
    similar: Mapping[int, Sequence[str]],
) -> None:
    """유사 제목 판정 결과를 쓴다. 둘 다 {행 id: 제목 토큰} 이고, similar 는 탈락으로 적는다."""
    rows = [{"id": i, "tokens": list(tokens), "rejected_by": None} for i, tokens in kept.items()]
    rows += [
        {"id": i, "tokens": list(tokens), "rejected_by": SIMILAR_TITLE}
        for i, tokens in similar.items()
    ]
    if not rows:
        return
    with conn.cursor() as cur:
        cur.executemany(UPDATE_DEDUPED_SQL, rows)


def select_unfinished_ids(conn: psycopg.Connection) -> list[int]:
    """판정이나 본문이 남은 행의 id 전부(id 순). 유사 제목 판정 전인 행은 들지 않는다."""
    return [int(i) for (i,) in conn.execute(SELECT_UNFINISHED_IDS_SQL).fetchall()]


def select_unjudged(conn: psycopg.Connection, ids: Iterable[int]) -> list[dict[str, Any]]:
    """ids 중 jev 판정이 남은 기사."""
    return _select_by_ids(conn, SELECT_UNJUDGED_SQL, ids)


def select_uncrawled(conn: psycopg.Connection, ids: Iterable[int]) -> list[dict[str, Any]]:
    """ids 중 판정을 통과했고 본문이 남은 기사. `_linked_stocks` 에 통과 종목과 유형이 있다."""
    return _select_by_ids(conn, SELECT_UNCRAWLED_SQL, ids)


def mark_judged(
    conn: psycopg.Connection,
    passed: Mapping[int, list[dict[str, Any]]],
    rejected: Mapping[int, str],
) -> None:
    """판정 결과를 쓴다. passed 는 {행 id: 통과 종목 [{stock_id, type}]}, rejected 는 {행 id: 사유}.

    판정이 실패해 다시 판정할 기사는 어느 쪽에도 넣지 않는다 — judged_at 이 NULL 로 남는다."""
    rows = [
        {"id": i, "relevance": Jsonb(linked), "rejected_by": None} for i, linked in passed.items()
    ]
    rows += [
        {"id": i, "relevance": Jsonb([]), "rejected_by": reason} for i, reason in rejected.items()
    ]
    if not rows:
        return
    with conn.cursor() as cur:
        cur.executemany(UPDATE_JUDGED_SQL, rows)


def mark_crawled(conn: psycopg.Connection, ids: Iterable[int]) -> None:
    """본문을 얻어 news 에 저장한 행을 끝난 것으로 적는다. news 저장과 같은 트랜잭션에서 부른다."""
    ids = sorted({int(i) for i in ids})
    if ids:
        conn.execute(UPDATE_CRAWLED_SQL, {"ids": ids})


def mark_rejected(conn: psycopg.Connection, rejected: Mapping[int, str]) -> None:
    """탈락 사유를 쓴다. rejected 는 {행 id: 사유}."""
    if not rejected:
        return
    with conn.cursor() as cur:
        cur.executemany(
            UPDATE_REJECTED_SQL,
            [{"id": i, "rejected_by": reason} for i, reason in rejected.items()],
        )


def _select_by_ids(conn: psycopg.Connection, sql: str, ids: Iterable[int]) -> list[dict[str, Any]]:
    ids = sorted({int(i) for i in ids})
    if not ids:
        return []
    return [_item(row) for row in conn.execute(sql, {"ids": ids}).fetchall()]


def _item(row: tuple) -> dict[str, Any]:
    """행을 필터·저장 단계가 읽는 기사 dict 로 바꾼다.

    pubDate 는 저장 단계와 중복 필터가 RFC 2822 문자열로 읽으므로 그 모양으로 돌려준다."""
    candidate_id, title, link, original_link, published_at, title_stocks, relevance = row
    item: dict[str, Any] = {
        "_candidate_id": int(candidate_id),
        "title": title,
        "link": link,
        "originallink": original_link or link,
        "pubDate": format_datetime(published_at),
        "_title_stocks": list(title_stocks or []),
    }
    if relevance:
        item["_linked_stocks"] = list(relevance)
    return item
