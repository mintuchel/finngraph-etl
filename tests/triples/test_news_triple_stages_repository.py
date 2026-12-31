"""news_triple_stages 저장소 — 단계마다 자기 대상만 보이는지. 로컬 ETL DB 가 필요하다."""

from __future__ import annotations

from datetime import date

from pipelines.triples.models import CandidateTriple, Entity
from pipelines.triples.repositories.news_triple_stages import (
    delete_stage,
    save_candidates,
    save_entities,
    select_unevaluated_items,
    select_unextracted_items,
    select_unfiltered_items,
)
from pipelines.triples.repositories.news_triples import mark_extracted

ENTITIES = [Entity(text="엘앤에프", stock_id=1), Entity(text="삼성SDI", stock_id=2)]
CANDIDATES = [
    CandidateTriple(
        subject=ENTITIES[0],
        object=ENTITIES[1],
        item="양극재",
        predicate="SUPPLIES_TO",
        source_sentence="원문",
        clause="엘앤에프가 삼성SDI에 양극재를 공급한다",
    )
]


def _promoted_news(conn, link) -> tuple[int, int]:
    """대표 기사가 승격된 클러스터. (news_id, cluster_id)"""
    news_id = conn.execute(
        "INSERT INTO news (title, body, link, published_at)"
        " VALUES ('t', '본문', %s, now()) RETURNING id",
        (link,),
    ).fetchone()[0]
    cluster_id = conn.execute(
        "INSERT INTO news_clusters (representative_id, article_count, first_published_at,"
        " mean_published_at, last_published_at) VALUES (%s, 3, now(), now(), now()) RETURNING id",
        (news_id,),
    ).fetchone()[0]
    return news_id, cluster_id


def _stages(conn, news_id) -> list[str]:
    """news_id 가 대상으로 보이는 단계."""
    selects = {
        "filter": select_unfiltered_items(conn, 3),
        "extract": select_unextracted_items(conn),
        "evaluate": select_unevaluated_items(conn),
    }
    return [name for name, items in selects.items() if news_id in {i["news_id"] for i in items}]


def test_article_moves_through_one_stage_at_a_time(db_conn):
    news_id, cluster_id = _promoted_news(db_conn, "https://t/stages-1")

    assert _stages(db_conn, news_id) == ["filter"]
    [item] = [i for i in select_unfiltered_items(db_conn, 3) if i["news_id"] == news_id]
    assert item == {"news_id": news_id, "title": "t", "body": "본문"}

    save_entities(db_conn, news_id, ENTITIES)
    assert _stages(db_conn, news_id) == ["extract"]
    [item] = [i for i in select_unextracted_items(db_conn) if i["news_id"] == news_id]
    assert item == {"news_id": news_id, "title": "t", "body": "본문", "entities": ENTITIES}

    save_candidates(db_conn, news_id, CANDIDATES)
    assert _stages(db_conn, news_id) == ["evaluate"]
    [item] = [i for i in select_unevaluated_items(db_conn) if i["news_id"] == news_id]
    assert item["cluster_id"] == cluster_id and item["candidates"] == CANDIDATES
    assert isinstance(item["mentioned_at"], date)

    mark_extracted(db_conn, news_id, has_triples=True)
    delete_stage(db_conn, news_id)
    assert _stages(db_conn, news_id) == []


def test_marking_without_a_stage_row_hides_the_article(db_conn):
    """종목이 모자라 엔티티 필터에서 끝난 기사는 행 없이 마킹만 남는다."""
    news_id, _ = _promoted_news(db_conn, "https://t/stages-2")

    mark_extracted(db_conn, news_id, has_triples=False)

    assert _stages(db_conn, news_id) == []


def test_refiltering_discards_stale_candidates(db_conn):
    news_id, _ = _promoted_news(db_conn, "https://t/stages-3")
    save_entities(db_conn, news_id, ENTITIES)
    save_candidates(db_conn, news_id, CANDIDATES)

    save_entities(db_conn, news_id, ENTITIES[:1])

    assert _stages(db_conn, news_id) == ["extract"]


def test_stage_row_is_deleted_with_its_article(db_conn):
    news_id, cluster_id = _promoted_news(db_conn, "https://t/stages-4")
    save_entities(db_conn, news_id, ENTITIES)

    db_conn.execute("DELETE FROM news_clusters WHERE id = %s", (cluster_id,))
    db_conn.execute("DELETE FROM news WHERE id = %s", (news_id,))

    count = db_conn.execute(
        "SELECT count(*) FROM news_triple_stages WHERE news_id = %s", (news_id,)
    ).fetchone()[0]
    assert count == 0
