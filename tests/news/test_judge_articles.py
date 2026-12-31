"""judge_articles job 단위 테스트. DB 와 jev 는 갈아끼우고 기록되는 판정과 실패 처리를 본다."""

from __future__ import annotations

from contextlib import contextmanager

import pytest

from pipelines.common import config
from pipelines.news.jobs import judge_articles as job
from pipelines.news.transformers.filters import relevance_filter
from pipelines.news.transformers.filters.relevance_filter import ArticleVerdict, CompanyVerdict

TITLE = "엘앤에프, 삼성SDI에 양극재 공급 계약"
TITLE_STOCKS = [
    {"stock_id": 100, "name": "엘앤에프", "surface": "엘앤에프"},
    {"stock_id": 300, "name": "삼성SDI", "surface": "삼성SDI"},
]


def _candidate(candidate_id: int, title: str = TITLE, title_stocks: list | None = None) -> dict:
    """장부 행 하나 (select_unjudged 가 돌려주는 모양)."""
    link = f"https://a/{candidate_id}"
    return {
        "_candidate_id": candidate_id,
        "title": title,
        "link": link,
        "originallink": link,
        "pubDate": "Wed, 09 Sep 2026 10:00:00 +0900",
        "_title_stocks": list(TITLE_STOCKS[:1] if title_stocks is None else title_stocks),
    }


@pytest.fixture
def wired(monkeypatch):
    monkeypatch.setenv("NEWS_LLM_MAX_CONCURRENCY", "2")
    config.get_settings.cache_clear()

    calls: dict = {
        "rows": [_candidate(1, title_stocks=TITLE_STOCKS), _candidate(2, "엘앤에프 주가 전망은")],
        "read": [],
        "judged": [],
        "relevance": [],
    }

    @contextmanager
    def fake_connection():
        yield object()

    def fake_unjudged(conn, ids):
        calls["read"].append(list(ids))
        return [row for row in calls["rows"] if row["_candidate_id"] in ids]

    monkeypatch.setattr(job, "connection", fake_connection)
    monkeypatch.setattr(job, "select_unjudged", fake_unjudged)
    monkeypatch.setattr(
        job,
        "mark_judged",
        lambda conn, passed, rejected: calls["judged"].append((dict(passed), dict(rejected))),
    )

    async def relevance(article):
        calls["relevance"].append((article.title, list(article.companies)))
        valid = "전망" not in article.title
        return ArticleVerdict(
            companies=[
                CompanyVerdict(
                    name=c["surface"],
                    is_company=True,
                    valid=valid,
                    type=None
                    if not valid
                    else ("deal" if c["surface"] == "엘앤에프" else "benefit"),
                )
                for c in article.companies
            ]
        )

    monkeypatch.setattr(relevance_filter, "get_relevance_judge", lambda: relevance)
    yield calls
    config.get_settings.cache_clear()


def _fail_titles_containing(monkeypatch, word: str) -> None:
    """제목에 word 가 든 기사만 jev 호출이 실패하게 한다."""
    judge = relevance_filter.get_relevance_judge()

    async def flaky(article):
        if word in article.title:
            raise RuntimeError("jev timeout")
        return await judge(article)

    monkeypatch.setattr(relevance_filter, "get_relevance_judge", lambda: flaky)


def test_run_judges_every_title_stock_and_records_the_chunk_at_once(wired):
    result = job.judge_articles([1, 2])

    assert wired["read"] == [[1, 2]]
    assert sorted(wired["relevance"]) == [
        ("엘앤에프 주가 전망은", [{"surface": "엘앤에프", "name": "엘앤에프"}]),
        (
            TITLE,
            [
                {"surface": "엘앤에프", "name": "엘앤에프"},
                {"surface": "삼성SDI", "name": "삼성SDI"},
            ],
        ),
    ]
    assert wired["judged"] == [
        (
            {1: [{"stock_id": 100, "type": "deal"}, {"stock_id": 300, "type": "benefit"}]},
            {2: "relevance"},
        )
    ]
    assert result == {"judged": 2, "passed": 1, "rejected": 1, "failed": 0}


def test_articles_already_judged_are_not_sent_to_jev_again(wired):
    """retry·다음 런이 같은 청크를 받아도 판정이 남은 행만 읽어 온다."""
    wired["rows"] = [_candidate(2, "엘앤에프 주가 전망은")]

    result = job.judge_articles([1, 2])

    assert [title for title, _ in wired["relevance"]] == ["엘앤에프 주가 전망은"]
    assert wired["judged"] == [({}, {2: "relevance"})]
    assert result["judged"] == 1


def test_chunk_with_nothing_left_to_judge_calls_nothing(wired):
    wired["rows"] = []

    assert job.judge_articles([1, 2]) == {"judged": 0, "passed": 0, "rejected": 0, "failed": 0}
    assert wired["relevance"] == [] and wired["judged"] == [({}, {})]


def test_run_with_no_candidates_does_nothing(wired):
    assert job.judge_articles([]) == {"judged": 0, "passed": 0, "rejected": 0, "failed": 0}
    assert wired["read"] == [] and wired["judged"] == []


def test_partial_failure_records_the_judged_and_fails_so_retry_judges_the_rest(wired, monkeypatch):
    wired["rows"].append(_candidate(3, "엘앤에프 유럽 공장 증설 수혜"))
    _fail_titles_containing(monkeypatch, "증설")

    with pytest.raises(RuntimeError, match="관련성 판정 실패 1건"):
        job.judge_articles([1, 2, 3])

    passed, rejected = wired["judged"][0]
    assert list(passed) == [1] and rejected == {2: "relevance"}


def test_final_attempt_gives_up_on_the_failed_articles(wired, monkeypatch):
    """마지막 시도에는 한 기사가 매 런을 실패시키지 않게 탈락으로 적고 넘어간다."""
    wired["rows"].append(_candidate(3, "엘앤에프 유럽 공장 증설 수혜"))
    _fail_titles_containing(monkeypatch, "증설")

    result = job.judge_articles([1, 2, 3], final_attempt=True)

    passed, rejected = wired["judged"][0]
    assert list(passed) == [1]
    assert rejected == {2: "relevance", 3: "judge_failed"}
    assert result == {"judged": 3, "passed": 1, "rejected": 2, "failed": 1}


def test_leftover_failures_on_retry_are_not_mistaken_for_an_outage(wired, monkeypatch):
    """retry 에서 남은 기사만 또 실패해도(판정 대상 전건 실패) 앞서 판정된 기사가 있으면 장애가 아니다."""
    wired["rows"] = [_candidate(3, "엘앤에프 유럽 공장 증설 수혜")]
    _fail_titles_containing(monkeypatch, "증설")

    with pytest.raises(RuntimeError, match="관련성 판정 실패 1건"):
        job.judge_articles([1, 2, 3])
    assert job.judge_articles([1, 2, 3], final_attempt=True)["rejected"] == 1
    assert wired["judged"][-1] == ({}, {3: "judge_failed"})


def test_run_records_nothing_when_every_call_fails(wired, monkeypatch):
    async def broken(article):
        raise RuntimeError("jev down")

    monkeypatch.setattr(relevance_filter, "get_relevance_judge", lambda: broken)
    with pytest.raises(RuntimeError, match="전건 실패"):
        job.judge_articles([1, 2], final_attempt=True)
    assert wired["judged"] == []


def _many(count: int, failing: int) -> list[dict]:
    """count 건 중 앞의 failing 건은 제목에 '증설'이 들어 판정 호출이 실패한다."""
    return [
        _candidate(n, "엘앤에프 유럽 공장 증설 수혜" if n <= failing else TITLE)
        for n in range(1, count + 1)
    ]


def test_final_attempt_does_not_drop_the_articles_when_most_of_them_failed(wired, monkeypatch):
    """일부가 먼저 판정된 뒤 장애가 나도, 대부분이 실패했으면 버리지 않고 다음 런에 넘긴다."""
    wired["rows"] = _many(10, failing=6)
    _fail_titles_containing(monkeypatch, "증설")

    with pytest.raises(RuntimeError, match="6/10"):
        job.judge_articles(list(range(1, 11)), final_attempt=True)

    passed, rejected = wired["judged"][0]
    assert sorted(passed) == [7, 8, 9, 10] and rejected == {}


def test_final_attempt_still_gives_up_on_a_few_stubborn_articles(wired, monkeypatch):
    wired["rows"] = _many(10, failing=4)
    _fail_titles_containing(monkeypatch, "증설")

    result = job.judge_articles(list(range(1, 11)), final_attempt=True)

    _, rejected = wired["judged"][0]
    assert rejected == {n: "judge_failed" for n in range(1, 5)}
    assert result["failed"] == 4


def test_stubborn_articles_left_alone_on_the_final_retry_are_still_given_up(wired, monkeypatch):
    """retry 에는 실패한 기사만 남는다. 그 시도만 보면 100% 실패지만 청크로 보면 일부다."""
    wired["rows"] = _many(5, failing=5)
    _fail_titles_containing(monkeypatch, "증설")

    result = job.judge_articles(list(range(1, 21)), final_attempt=True)

    assert wired["judged"][-1][1] == {n: "judge_failed" for n in range(1, 6)}
    assert result["failed"] == 5
