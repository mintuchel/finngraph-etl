"""후보 장부(news_candidates) 저장소 DB 테스트. 2001년 날짜를 써서 실데이터와 섞이지 않게 한다."""

from __future__ import annotations

from datetime import datetime, timedelta

from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.news.repositories import news_candidates as repo
from pipelines.news.utils.article_fields import url_hash

T0 = datetime(2001, 9, 1, 9, tzinfo=SEOUL_TIMEZONE)
PREFIX = "https://candidates.test/"


def _article(name: str, title: str = "엘앤에프, 삼성SDI에 양극재 공급", **overrides) -> dict:
    """제목 필터를 통과한 기사 (검색 task 가 넣는 모양)."""
    return {
        "title": title,
        "link": f"{PREFIX}{name}",
        "originallink": f"{PREFIX}press/{name}",
        "pubDate": "Sat, 01 Sep 2001 10:00:00 +0900",
        "_title_stocks": [
            {"stock_id": 100, "name": "엘앤에프", "surface": "엘앤에프"},
            {"stock_id": 300, "name": "삼성SDI", "surface": "삼성SDI"},
        ],
        **overrides,
    }


def _ids(conn, *names: str) -> list[int]:
    rows = dict(
        conn.execute(
            "SELECT link, id FROM news_candidates WHERE link = ANY(%s)",
            ([f"{PREFIX}{name}" for name in names],),
        ).fetchall()
    )
    return [rows[f"{PREFIX}{name}"] for name in names]


def _mine(items: list[dict]) -> list[dict]:
    """로컬 DB 의 다른 행을 빼고 이 테스트가 넣은 행만."""
    return [item for item in items if item["link"].startswith(PREFIX)]


def test_insert_candidates_keeps_one_row_per_link(db_conn):
    assert repo.insert_candidates(db_conn, [_article("a"), _article("b")]) == 2
    again = _article("a", title="다른 검색에 걸린 사본", _title_stocks=[])
    assert repo.insert_candidates(db_conn, [again, _article("c")]) == 1

    row = db_conn.execute(
        "SELECT title, original_link, published_at, title_stocks, title_tokens, judged_at,"
        "       relevance, crawled_at, rejected_by, collected_at IS NOT NULL"
        "  FROM news_candidates WHERE link = %s",
        (f"{PREFIX}a",),
    ).fetchone()
    assert row == (
        "엘앤에프, 삼성SDI에 양극재 공급",
        f"{PREFIX}press/a",
        datetime(2001, 9, 1, 10, tzinfo=SEOUL_TIMEZONE),
        [
            {"stock_id": 100, "name": "엘앤에프", "surface": "엘앤에프"},
            {"stock_id": 300, "name": "삼성SDI", "surface": "삼성SDI"},
        ],
        None,
        None,
        None,
        None,
        None,
        True,
    )


def test_db_hash_columns_match_the_hash_the_filter_computes(db_conn):
    article = _article("기사?idxno=1&q=삼성", originallink=f"{PREFIX}press/원문?id=1")
    repo.insert_candidates(db_conn, [article])

    row = db_conn.execute(
        "SELECT link_hash, original_link_hash FROM news_candidates WHERE link = %s",
        (article["link"],),
    ).fetchone()
    assert row == (url_hash(article["link"]), url_hash(article["originallink"]))


def test_remove_known_by_url_drops_articles_already_in_the_ledger(db_conn):
    repo.insert_candidates(
        db_conn,
        [
            _article("stored"),
            _article("naver/9", originallink=f"{PREFIX}News/articleView.html?idxno=7"),
        ],
    )
    repo.mark_rejected(db_conn, {_ids(db_conn, "stored")[0]: repo.RELEVANCE})

    kept = repo.remove_known_by_url(
        db_conn,
        [
            _article("stored"),
            _article("naver/10", originallink=f"{PREFIX}News/articleView.html?idxno=7"),
            _article("News/articleView.html?idxno=8"),
            _article("new"),
        ],
    )

    assert [item["link"] for item in kept] == [
        f"{PREFIX}News/articleView.html?idxno=8",
        f"{PREFIX}new",
    ]
    assert repo.remove_known_by_url(db_conn, []) == []


def test_each_stage_selects_only_rows_still_waiting_for_it(db_conn):
    """행은 검색 → 유사 제목 → 판정 → 본문 순으로 넘어가고, 탈락하면 뒤 단계에 나오지 않는다."""
    repo.insert_candidates(
        db_conn, [_article(name) for name in ("keep", "copy", "invalid", "flaky")]
    )
    keep, copy, invalid, flaky = _ids(db_conn, "keep", "copy", "invalid", "flaky")
    mine = [keep, copy, invalid, flaky]

    fresh = _mine(repo.select_undeduped(db_conn))
    assert [item["_candidate_id"] for item in fresh] == mine
    assert fresh[0] == {
        "_candidate_id": keep,
        "title": "엘앤에프, 삼성SDI에 양극재 공급",
        "link": f"{PREFIX}keep",
        "originallink": f"{PREFIX}press/keep",
        "pubDate": fresh[0]["pubDate"],
        "_title_stocks": [
            {"stock_id": 100, "name": "엘앤에프", "surface": "엘앤에프"},
            {"stock_id": 300, "name": "삼성SDI", "surface": "삼성SDI"},
        ],
    }
    from pipelines.news.utils.article_fields import parse_pub_date

    assert parse_pub_date(fresh[0]["pubDate"]) == datetime(2001, 9, 1, 10, tzinfo=SEOUL_TIMEZONE)
    assert not set(mine) & set(repo.select_unfinished_ids(db_conn))

    tokens = ["엘앤에프", "삼성sdi", "양극재", "공급"]
    repo.mark_deduped(db_conn, {keep: tokens, invalid: [], flaky: tokens}, {copy: tokens})
    assert _mine(repo.select_undeduped(db_conn)) == []
    unfinished = [i for i in repo.select_unfinished_ids(db_conn) if i in mine]
    assert unfinished == [keep, invalid, flaky]
    unjudged = repo.select_unjudged(db_conn, mine)
    assert [item["_candidate_id"] for item in unjudged] == [keep, invalid, flaky]
    assert repo.select_uncrawled(db_conn, mine) == []

    passed = [{"stock_id": 100, "type": "deal"}, {"stock_id": 300, "type": "benefit"}]
    repo.mark_judged(db_conn, {keep: passed}, {invalid: repo.RELEVANCE})
    assert [item["_candidate_id"] for item in repo.select_unjudged(db_conn, mine)] == [flaky]
    uncrawled = repo.select_uncrawled(db_conn, mine)
    assert [item["_candidate_id"] for item in uncrawled] == [keep]
    assert uncrawled[0]["_linked_stocks"] == passed
    assert [i for i in repo.select_unfinished_ids(db_conn) if i in mine] == [keep, flaky]
    assert db_conn.execute(
        "SELECT judged_at IS NOT NULL, relevance, rejected_by FROM news_candidates WHERE id = %s",
        (invalid,),
    ).fetchone() == (True, [], "relevance")

    repo.mark_crawled(db_conn, [keep])
    assert repo.select_uncrawled(db_conn, mine) == []
    assert [i for i in repo.select_unfinished_ids(db_conn) if i in mine] == [flaky]

    assert repo.select_unjudged(db_conn, []) == [] and repo.select_uncrawled(db_conn, []) == []
    repo.mark_deduped(db_conn, {}, {})
    repo.mark_judged(db_conn, {}, {})
    repo.mark_crawled(db_conn, [])
    repo.mark_rejected(db_conn, {})


def test_select_titles_published_between_is_inclusive_and_skips_rejected_and_undeduped(db_conn):
    for n, at in enumerate((T0 - timedelta(days=2), T0, T0 + timedelta(days=1))):
        db_conn.execute(
            "INSERT INTO news_candidates (title, link, published_at, title_tokens)"
            " VALUES (%s, %s, %s, %s)",
            (f"제목 창 테스트 {n}", f"{PREFIX}window/{n}", at, ["제목", "창", str(n)]),
        )
    db_conn.execute(
        "INSERT INTO news_candidates (title, link, published_at) VALUES (%s, %s, %s)",
        ("제목 창 테스트 판정 전", f"{PREFIX}window/fresh", T0),
    )
    db_conn.execute(
        "INSERT INTO news_candidates (title, link, published_at, title_tokens, rejected_by)"
        " VALUES (%s, %s, %s, %s, 'relevance')",
        ("제목 창 테스트 탈락", f"{PREFIX}window/rejected", T0, ["제목", "창"]),
    )

    found = repo.select_titles_published_between(db_conn, T0, T0 + timedelta(days=1))

    assert sorted(row for row in found if row[0].startswith("제목 창 테스트")) == [
        ("제목 창 테스트 1", T0, ["제목", "창", "1"]),
        ("제목 창 테스트 2", T0 + timedelta(days=1), ["제목", "창", "2"]),
    ]
