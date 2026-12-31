"""dedupe_articles job 단위 테스트. DB 는 갈아끼우고 유사 제목 탈락과 청크 분할을 본다."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import timedelta

import pytest

from pipelines.common import config
from pipelines.news.jobs import dedupe_articles as job
from pipelines.news.transformers.title_tokens import title_tokens
from pipelines.news.utils.article_fields import parse_pub_date
from pipelines.stocks.matcher import MatcherEntry, StockMatcher

STOCK_MATCHER = StockMatcher(
    {
        "엘앤에프": MatcherEntry(stock_id=100, ticker="066970", name="엘앤에프"),
        "삼성SDI": MatcherEntry(stock_id=300, ticker="006400", name="삼성SDI"),
    }
)
TITLE = "엘앤에프, 삼성SDI에 양극재 공급 계약"
COPY = "엘앤에프, 삼성SDI와 양극재 공급 계약 체결"
OTHER = "엘앤에프 2분기 흑자 전환"


def _candidate(candidate_id: int, title: str, pub: str = "Wed, 09 Sep 2026 10:00:00 +0900") -> dict:
    """장부 행 하나 (select_undeduped 가 돌려주는 모양)."""
    link = f"https://a/{candidate_id}"
    return {
        "_candidate_id": candidate_id,
        "title": title,
        "link": link,
        "originallink": link,
        "pubDate": pub,
        "_title_stocks": [],
    }


@pytest.fixture
def wired(monkeypatch):
    monkeypatch.setenv("NEWS_TITLE_DUPLICATE_DAYS", "1")
    monkeypatch.setenv("NEWS_TITLE_DUPLICATE_MIN", "0.5")
    monkeypatch.setenv("NEWS_ARTICLE_CHUNK_SIZE", "2")
    config.get_settings.cache_clear()

    calls: dict = {
        "fresh": [],
        "stored_titles": [],
        "leftover": [],
        "deduped": [],
        "matcher_loads": 0,
    }

    @contextmanager
    def fake_connection():
        yield object()

    def fake_matcher():
        calls["matcher_loads"] += 1
        return STOCK_MATCHER

    def fake_titles(conn, since, until):
        calls["title_window"] = (since, until)
        return calls["stored_titles"]

    def fake_mark(conn, kept, similar):
        calls["deduped"].append((dict(kept), dict(similar)))

    def fake_unfinished(conn):
        kept = calls["deduped"][-1][0] if calls["deduped"] else {}
        return sorted([*calls["leftover"], *kept])

    monkeypatch.setattr(job, "connection", fake_connection)
    monkeypatch.setattr(job, "get_stock_matcher", fake_matcher)
    monkeypatch.setattr(job, "select_undeduped", lambda conn: calls["fresh"])
    monkeypatch.setattr(job, "select_titles_published_between", fake_titles)
    monkeypatch.setattr(job, "mark_deduped", fake_mark)
    monkeypatch.setattr(job, "select_unfinished_ids", fake_unfinished)
    yield calls
    config.get_settings.cache_clear()


def test_run_drops_title_copies_within_the_batch_and_chunks_what_is_left(wired):
    wired["fresh"] = [
        _candidate(11, COPY, "Wed, 09 Sep 2026 11:00:00 +0900"),
        _candidate(12, TITLE),
        _candidate(13, OTHER),
    ]

    chunks = job.dedupe_articles()

    kept, similar = wired["deduped"][0]
    assert kept == {
        12: title_tokens(TITLE, STOCK_MATCHER),
        13: title_tokens(OTHER, STOCK_MATCHER),
    }
    assert similar == {11: title_tokens(COPY, STOCK_MATCHER)}
    assert kept[12][:2] == ["엘앤에프", "삼성sdi"]
    assert chunks == [[12, 13]]


def test_run_drops_copies_of_titles_already_kept_in_the_ledger(wired):
    """하루 안에 발행돼 장부에 남아 있는 기사와 제목이 거의 같으면 jev 에 보내지 않는다."""
    published_at = parse_pub_date("Wed, 09 Sep 2026 10:00:00 +0900")
    wired["stored_titles"] = [(COPY, published_at, title_tokens(COPY, STOCK_MATCHER))]
    wired["fresh"] = [_candidate(11, TITLE)]

    chunks = job.dedupe_articles()

    assert wired["title_window"] == (
        published_at - timedelta(days=1),
        published_at + timedelta(days=1),
    )
    assert wired["deduped"] == [({}, {11: title_tokens(TITLE, STOCK_MATCHER)})]
    assert chunks == []


def test_chunks_include_articles_left_over_from_earlier_runs(wired):
    """판정이나 본문 단계가 실패해 남은 행은 이번 런이 넣은 기사와 함께 청크에 든다."""
    wired["leftover"] = [3, 7, 8]
    wired["fresh"] = [_candidate(11, TITLE)]

    assert job.dedupe_articles() == [[3, 7], [8, 11]]
    assert job.dedupe_articles(chunk_size=3) == [[3, 7, 8], [11]]


def test_run_with_no_new_candidates_still_returns_leftovers_without_loading_the_matcher(wired):
    wired["leftover"] = [3]

    assert job.dedupe_articles() == [[3]]
    assert wired["deduped"] == [({}, {})]
    assert wired["matcher_loads"] == 0 and "title_window" not in wired


def test_run_caps_the_number_of_chunks_so_the_rest_waits_for_the_next_run(wired, monkeypatch):
    monkeypatch.setattr(job, "MAX_ARTICLE_CHUNKS", 2)
    wired["leftover"] = [1, 2, 3, 4, 5, 6, 7]

    assert job.dedupe_articles() == [[1, 2], [3, 4]]


def test_run_rejects_a_chunk_size_below_one(wired):
    with pytest.raises(ValueError, match="청크 크기"):
        job.dedupe_articles(chunk_size=0)
