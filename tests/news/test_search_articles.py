"""search_articles job 단위 테스트. 네이버와 DB 는 갈아끼우고 종목별 커밋과 수집 기간을 본다."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta

import pytest

from pipelines.common.failures import AuthError, FailureRateExceeded
from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.news.extractors.search_collector import NewsSearchBlocked, NewsSearchError
from pipelines.news.jobs import search_articles as job
from pipelines.news.transformers import stock_matches
from pipelines.stocks.matcher import MatcherEntry, StockMatcher

STOCK_MATCHER = StockMatcher(
    {
        "엘앤에프": MatcherEntry(stock_id=100, ticker="066970", name="엘앤에프"),
        "에코프로": MatcherEntry(stock_id=200, ticker="086520", name="에코프로"),
        "삼성SDI": MatcherEntry(stock_id=300, ticker="006400", name="삼성SDI"),
    }
)


class FakeClient:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return None


def _raw(title: str, link: str) -> dict:
    return {
        "title": title,
        "link": link,
        "originallink": link,
        "pubDate": "Wed, 09 Sep 2026 10:00:00 +0900",
    }


@pytest.fixture
def wired(monkeypatch):
    """검색어마다 응답 item 하나를 돌려준다 — 제목에 검색 종목이 들어 있어 제목 필터를 통과한다."""
    calls: dict = {
        "fetched": [],
        "cutoffs": [],
        "inserted": [],
        "known": set(),
        "broken": {},
        "responses": {},
        "events": [],
    }
    names = {100: "엘앤에프", 200: "에코프로"}

    @contextmanager
    def fake_connection():
        calls["events"].append("open")
        yield object()
        calls["events"].append("commit")

    monkeypatch.setattr(job, "connection", fake_connection)
    monkeypatch.setattr(job, "validate_search_settings", lambda: None)
    monkeypatch.setattr(job, "HttpClient", lambda **kwargs: FakeClient())
    monkeypatch.setattr(stock_matches, "get_stock_matcher", lambda: STOCK_MATCHER)
    monkeypatch.setattr(
        job, "select_names_by_id", lambda conn, ids: {i: names[i] for i in ids if i in names}
    )
    monkeypatch.setattr(job, "select_active_keywords", lambda conn: ["공급", "특징주"])

    def fake_cutoff(started_at, lookback_days):
        calls["cutoffs"].append((started_at, lookback_days))
        return started_at - timedelta(days=lookback_days)

    monkeypatch.setattr(job, "collection_cutoff", fake_cutoff)

    def fake_fetch(client, search_query, cutoff, max_pages):
        calls["fetched"].append((search_query, cutoff, max_pages))
        if search_query in calls["broken"]:
            raise calls["broken"][search_query]
        if search_query in calls["responses"]:
            return calls["responses"][search_query]
        name, keyword = search_query.split(",")
        return [_raw(f"<b>{name}</b> {keyword} 계약", f"https://n/{search_query}")]

    monkeypatch.setattr(job, "fetch_query_hits", fake_fetch)
    monkeypatch.setattr(
        job,
        "remove_known_by_url",
        lambda conn, items: [i for i in items if i["link"] not in calls["known"]],
    )

    def fake_insert(conn, items):
        calls["events"].append("insert")
        calls["inserted"].append(
            [(i["link"], i["title"], [s["stock_id"] for s in i["_title_stocks"]]) for i in items]
        )
        return len(items)

    monkeypatch.setattr(job, "insert_candidates", fake_insert)
    return calls


def test_run_searches_every_keyword_and_commits_each_stock(wired):
    before = datetime.now(SEOUL_TIMEZONE)

    result = job.search_articles([100, 200], lookback_days=30, max_pages=2)

    assert [f[0] for f in wired["fetched"]] == [
        "엘앤에프,공급",
        "엘앤에프,특징주",
        "에코프로,공급",
        "에코프로,특징주",
    ]
    [(started_at, lookback_days)] = wired["cutoffs"]
    assert before <= started_at <= datetime.now(SEOUL_TIMEZONE) and lookback_days == 30
    assert {f[1:] for f in wired["fetched"]} == {(started_at - timedelta(days=30), 2)}
    assert wired["inserted"] == [
        [
            ("https://n/엘앤에프,공급", "엘앤에프 공급 계약", [100]),
            ("https://n/엘앤에프,특징주", "엘앤에프 특징주 계약", [100]),
        ],
        [
            ("https://n/에코프로,공급", "에코프로 공급 계약", [200]),
            ("https://n/에코프로,특징주", "에코프로 특징주 계약", [200]),
        ],
    ]
    assert wired["events"] == ["open", "commit"] + ["open", "insert", "commit"] * 2
    assert result == {"stock_ids": [100, 200], "collected": 4}


def test_title_filter_runs_here_because_it_depends_on_the_searched_stock(wired):
    """제목에 검색 종목이 없는 기사는 넣지 않는다. 다른 종목 검색에 걸리면 그때 들어간다."""
    wired["responses"] = {
        "엘앤에프,공급": [
            _raw("코스피 7000선 사수", "https://n/market"),
            _raw("에코프로, 삼성SDI에 양극재 공급", "https://n/eco"),
        ],
        "엘앤에프,특징주": [],
        "에코프로,공급": [_raw("에코프로, 삼성SDI에 양극재 공급", "https://n/eco")],
        "에코프로,특징주": [],
    }

    result = job.search_articles([100, 200], lookback_days=30)

    assert wired["inserted"] == [
        [],
        [("https://n/eco", "에코프로, 삼성SDI에 양극재 공급", [200, 300])],
    ]
    assert result == {"stock_ids": [100, 200], "collected": 1}


def test_articles_already_in_the_ledger_or_repeated_across_keywords_are_not_inserted(wired):
    same = _raw("엘앤에프 공급 계약", "https://n/same")
    wired["responses"] = {
        "엘앤에프,공급": [same, _raw("엘앤에프 증설 발표", "https://n/known")],
        "엘앤에프,특징주": [same],
    }
    wired["known"] = {"https://n/known"}

    result = job.search_articles([100], lookback_days=30)

    assert wired["inserted"] == [[("https://n/same", "엘앤에프 공급 계약", [100])]]
    assert result == {"stock_ids": [100], "collected": 1}


def test_every_run_searches_every_stock_again(wired):
    """어디까지 읽었는지 기억하지 않는다 — retry 든 다음 런이든 받은 종목을 전부 다시 검색하고,
    앞서 넣은 기사는 장부에서 걸러진다."""
    job.search_articles([100, 200], lookback_days=30)
    wired["known"] = {link for rows in wired["inserted"] for link, _, _ in rows}
    wired["fetched"].clear()
    wired["inserted"].clear()

    result = job.search_articles([100, 200], lookback_days=30)

    assert len(wired["fetched"]) == 4
    assert wired["inserted"] == [[], []]
    assert result == {"stock_ids": [100, 200], "collected": 0}


def test_unknown_stock_ids_are_ignored(wired):
    assert job.search_articles([100, 999], lookback_days=30) == {"stock_ids": [100], "collected": 2}


def test_stock_failure_is_isolated(wired, monkeypatch):
    wired["broken"] = {"엘앤에프,특징주": NewsSearchError("boom")}
    rates: list[tuple[int, int]] = []
    monkeypatch.setattr(
        job, "check_failure_rate", lambda failed, total: rates.append((failed, total))
    )

    result = job.search_articles([100, 200], lookback_days=30)

    assert rates == [(1, 2)]

    assert [[link for link, _, _ in rows] for rows in wired["inserted"]] == [
        ["https://n/에코프로,공급", "https://n/에코프로,특징주"]
    ]
    assert result == {"stock_ids": [200], "collected": 2}


def test_run_fails_when_the_failure_rate_is_exceeded_but_keeps_the_committed_stocks(wired):
    wired["broken"] = {"엘앤에프,공급": NewsSearchError("boom")}

    with pytest.raises(FailureRateExceeded):
        job.search_articles([100, 200], lookback_days=30)

    assert [[link for link, _, _ in rows] for rows in wired["inserted"]] == [
        ["https://n/에코프로,공급", "https://n/에코프로,특징주"]
    ]


def test_block_stops_the_remaining_stocks_and_is_raised(wired):
    """429 는 종목마다 두드리지 않고 그 자리에서 올린다. 앞 종목의 후보는 이미 커밋돼 있다."""
    wired["broken"] = {"에코프로,공급": NewsSearchBlocked("quota")}

    with pytest.raises(NewsSearchBlocked):
        job.search_articles([100, 200], lookback_days=30)

    assert [f[0] for f in wired["fetched"]] == ["엘앤에프,공급", "엘앤에프,특징주", "에코프로,공급"]
    assert len(wired["inserted"]) == 1


def test_non_retryable_error_stops_at_the_first_stock(wired):
    wired["broken"] = {"엘앤에프,공급": AuthError("403")}

    with pytest.raises(AuthError):
        job.search_articles([100, 200], lookback_days=30)

    assert [f[0] for f in wired["fetched"]] == ["엘앤에프,공급"]


def test_run_with_no_stocks_does_nothing(wired):
    assert job.search_articles([], lookback_days=30) == {"stock_ids": [], "collected": 0}
    assert wired["fetched"] == [] and wired["events"] == []


def test_run_raises_when_no_active_keywords(wired, monkeypatch):
    monkeypatch.setattr(job, "select_active_keywords", lambda conn: [])

    with pytest.raises(RuntimeError, match="search_queries"):
        job.search_articles([100], lookback_days=30)

    assert wired["fetched"] == [] and wired["inserted"] == []
