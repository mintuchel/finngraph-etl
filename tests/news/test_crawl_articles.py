"""crawl_articles job 단위 테스트. 크롤링과 DB 는 갈아끼우고 저장·장부 기록을 본다."""

from __future__ import annotations

from contextlib import contextmanager

import pytest

from pipelines.common.failures import FailureRateExceeded
from pipelines.news.jobs import crawl_articles as job

BODY = "엘앤에프가 삼성SDI에 양극재를 공급한다. 원료는 포스코퓨처엠이 댄다. " * 10
TITLE = "엘앤에프, 삼성SDI에 양극재 공급 계약"


def _candidate(candidate_id: int, stock_id: int = 100) -> dict:
    """판정을 통과한 장부 행 하나 (select_uncrawled 가 돌려주는 모양)."""
    link = f"https://a/{candidate_id}"
    return {
        "_candidate_id": candidate_id,
        "title": TITLE,
        "link": link,
        "originallink": link,
        "pubDate": "Wed, 09 Sep 2026 10:00:00 +0900",
        "_title_stocks": [],
        "_linked_stocks": [{"stock_id": stock_id, "type": "deal"}],
    }


@pytest.fixture
def wired(monkeypatch):
    calls: dict = {
        "rows": [_candidate(1), _candidate(2), _candidate(3)],
        "read": [],
        "crawled": [],
        "saved": [],
        "marked": [],
        "rejected": [],
        "no_body": set(),
        "outage": set(),
        "unsavable": set(),
        "events": [],
    }

    class FakeConn:
        @contextmanager
        def transaction(self):
            calls["events"].append("begin")
            yield
            calls["events"].append("commit")

    @contextmanager
    def fake_connection():
        yield FakeConn()

    def fake_uncrawled(conn, ids):
        calls["read"].append(list(ids))
        return [row for row in calls["rows"] if row["_candidate_id"] in ids]

    def fake_fetch(items):
        calls["crawled"].append([i["link"] for i in items])
        for item in items:
            if item["_candidate_id"] in calls["outage"]:
                item["_text"] = ""
                item["_fetch_outage"] = True
            elif item["_candidate_id"] in calls["no_body"]:
                item["_text"] = ""
                item["_body_rejected"] = "subscription"
            else:
                item["_text"] = BODY
        return items

    def fake_save(conn, items):
        calls["events"].append("save")
        saved = [i for i in items if i["_candidate_id"] not in calls["unsavable"]]
        calls["saved"].append(
            [(i["link"], [(s["stock_id"], s["type"]) for s in i["_linked_stocks"]]) for i in saved]
        )
        for n, item in enumerate(saved, 900):
            item["_news_id"] = n
        return {
            "inserted_count": len(saved),
            "skipped_existing_count": 0,
            "failed_count": len(items) - len(saved),
            "linked_count": sum(len(i["_linked_stocks"]) for i in saved),
        }

    def fake_mark_crawled(conn, ids):
        calls["events"].append("mark")
        calls["marked"].append(list(ids))

    monkeypatch.setattr(job, "connection", fake_connection)
    monkeypatch.setattr(job, "select_uncrawled", fake_uncrawled)
    monkeypatch.setattr(job, "fetch_article_body", fake_fetch)
    monkeypatch.setattr(job, "save_news", fake_save)
    monkeypatch.setattr(job, "mark_crawled", fake_mark_crawled)
    monkeypatch.setattr(
        job, "mark_rejected", lambda conn, rejected: calls["rejected"].append(dict(rejected))
    )
    return calls


def test_run_crawls_saves_with_the_judged_stocks_and_marks_the_ledger_in_one_transaction(wired):
    result = job.crawl_articles([1, 2, 3])

    assert wired["read"] == [[1, 2, 3]]
    assert wired["crawled"] == [["https://a/1", "https://a/2", "https://a/3"]]
    assert wired["saved"] == [[(f"https://a/{n}", [(100, "deal")]) for n in (1, 2, 3)]]
    assert wired["marked"] == [[1, 2, 3]] and wired["rejected"] == [{}]
    assert wired["events"] == ["begin", "save", "mark", "commit"]
    assert result == {"saved": 3, "linked": 3}


def test_articles_without_a_usable_body_are_rejected_not_retried(wired):
    wired["no_body"] = {2}

    result = job.crawl_articles([1, 2, 3])

    assert [link for link, _ in wired["saved"][0]] == ["https://a/1", "https://a/3"]
    assert wired["marked"] == [[1, 3]]
    assert wired["rejected"] == [{2: "no_body"}]
    assert result == {"saved": 2, "linked": 2}


def test_outage_below_the_threshold_is_dropped_like_any_other_missing_body(wired):
    wired["rows"] = [_candidate(n) for n in range(1, 21)]
    wired["outage"] = set(range(1, 7))

    result = job.crawl_articles(list(range(1, 21)))

    assert wired["rejected"] == [{n: "no_body" for n in range(1, 7)}]
    assert result == {"saved": 14, "linked": 14}


def test_outage_above_the_threshold_saves_what_it_got_and_fails_without_rejecting(wired):
    wired["rows"] = [_candidate(n) for n in range(1, 21)]
    wired["outage"] = set(range(1, 8))
    wired["no_body"] = {20}

    with pytest.raises(FailureRateExceeded, match="7/20"):
        job.crawl_articles(list(range(1, 21)))

    assert wired["marked"] == [list(range(8, 20))]
    assert wired["rejected"] == [{20: "no_body"}]
    assert wired["events"] == ["begin", "save", "mark", "commit"]


def test_retry_judges_the_outage_against_the_whole_chunk(wired):
    wired["rows"] = [_candidate(n) for n in range(1, 8)]
    wired["outage"] = set(range(1, 8))

    with pytest.raises(FailureRateExceeded, match="7/20"):
        job.crawl_articles(list(range(1, 21)))

    assert wired["rejected"] == [{}]


def test_small_chunks_do_not_fail_on_outage_ratio(wired):
    wired["outage"] = {1, 2}

    result = job.crawl_articles([1, 2, 3])

    assert wired["rejected"] == [{1: "no_body", 2: "no_body"}]
    assert result == {"saved": 1, "linked": 1}


def test_articles_that_fail_to_save_are_marked_so_they_do_not_loop(wired):
    wired["unsavable"] = {3}

    result = job.crawl_articles([1, 2, 3])

    assert wired["marked"] == [[1, 2]]
    assert wired["rejected"] == [{3: "save_failed"}]
    assert result == {"saved": 2, "linked": 2}


def test_only_articles_still_waiting_for_a_body_are_crawled(wired):
    """retry·다음 런이 같은 청크를 받아도 저장이 끝난 행은 읽어 오지 않는다."""
    wired["rows"] = [_candidate(3)]

    assert job.crawl_articles([1, 2, 3]) == {"saved": 1, "linked": 1}
    assert wired["crawled"] == [["https://a/3"]]


def test_run_with_no_candidates_does_nothing(wired):
    assert job.crawl_articles([]) == {"saved": 0, "linked": 0}
    assert wired["read"] == [] and wired["crawled"] == []


def test_news_and_ledger_roll_back_together(wired, monkeypatch):
    """장부 기록이 실패하면 기사 저장도 함께 롤백돼야 한다 — 저장소는 커밋하지 않는다."""
    import psycopg

    from pipelines.common.config import get_settings
    from pipelines.news.repositories import news as news_repo

    url = get_settings().database_url
    try:
        seed = psycopg.connect(url, connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("로컬 ETL DB가 필요하다: docker compose up -d db")
    with seed:
        seed.execute("DELETE FROM news WHERE link = 'https://tx/1'")
        stock_id = seed.execute(
            "INSERT INTO stocks (name, ticker, exchange) VALUES ('트랜잭션테스트', 'TX9999', 'KOSPI')"
            " ON CONFLICT (ticker) DO UPDATE SET name = EXCLUDED.name RETURNING id"
        ).fetchone()[0]
    seed.close()
    try:

        @contextmanager
        def real_connection():
            with psycopg.connect(url) as conn:
                yield conn

        row = {**_candidate(1, stock_id), "link": "https://tx/1", "originallink": "https://tx/1"}
        monkeypatch.setattr(job, "connection", real_connection)
        monkeypatch.setattr(job, "select_uncrawled", lambda conn, ids: [row])
        monkeypatch.setattr(job, "save_news", news_repo.save_news)

        def boom(conn, ids):
            raise RuntimeError("ledger down")

        monkeypatch.setattr(job, "mark_crawled", boom)

        with pytest.raises(RuntimeError, match="ledger"):
            job.crawl_articles([1])

        with psycopg.connect(url) as check:
            assert (
                check.execute("SELECT count(*) FROM news WHERE link = 'https://tx/1'").fetchone()[0]
                == 0
            )
    finally:
        with psycopg.connect(url) as cleanup:
            cleanup.execute("DELETE FROM news WHERE link = 'https://tx/1'")
            cleanup.execute("DELETE FROM stocks WHERE ticker = 'TX9999'")
