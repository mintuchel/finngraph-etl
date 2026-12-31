from __future__ import annotations

from datetime import datetime, timedelta

import pytest

from pipelines.common import config
from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.news.extractors import search_collector as sc
from pipelines.news.extractors.search_collector import StockQuery
from pipelines.news.utils.article_fields import parse_pub_date

NOW = datetime(2026, 9, 9, 12, tzinfo=SEOUL_TIMEZONE)


def _raw(i: int, pub: datetime) -> dict:
    return {
        "title": f"<b>엘앤에프</b> 기사 {i}",
        "description": "설명",
        "link": f"https://n.news.naver.com/a/{i}",
        "originallink": f"https://press/a/{i}",
        "pubDate": pub.strftime("%a, %d %b %Y %H:%M:%S +0900"),
    }


class FakeClient:
    """start 값마다 돌려줄 페이지를 정해 둔다. 호출(키워드, start, 헤더)을 기록한다."""

    def __init__(self, pages: dict[int, list[dict]]):
        self.pages = pages
        self.calls: list[tuple[str, int, dict]] = []

    def get_json(self, url, params=None, headers=None):
        assert url == sc.NAVER_SEARCH_URL
        self.calls.append((params["query"], params["start"], headers))
        return {"items": self.pages.get(params["start"], [])}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return None


@pytest.fixture
def settings(monkeypatch):
    monkeypatch.setenv("NAVER_CLIENT_ID", "id")
    monkeypatch.setenv("NAVER_CLIENT_SECRET", "secret")
    monkeypatch.setenv("NEWS_SEARCH_MAX_PAGES", "3")
    config.get_settings.cache_clear()
    yield config.get_settings()
    config.get_settings.cache_clear()


def test_validate_search_settings_requires_keys(monkeypatch):
    monkeypatch.setenv("NAVER_CLIENT_ID", "")
    config.get_settings.cache_clear()
    with pytest.raises(RuntimeError, match="NAVER"):
        sc.validate_search_settings()
    config.get_settings.cache_clear()


def test_build_queries_and_cutoff(settings):
    query = StockQuery(stock_id=1, name="엘앤에프")
    assert sc.build_search_queries(query, ["특징주", "수혜"]) == [
        "엘앤에프,특징주",
        "엘앤에프,수혜",
    ]
    assert sc.build_search_queries(query, []) == []
    assert sc.collection_cutoff(NOW, lookback_days=1) == NOW - timedelta(hours=24)
    assert sc.collection_cutoff(NOW, lookback_days=90) == NOW - timedelta(days=90)


def test_build_queries_requires_keywords(settings):
    query = StockQuery(stock_id=1, name="엘앤에프")
    with pytest.raises(TypeError):
        sc.build_search_queries(query)


def test_parse_pub_date_reads_naver_rfc2822_with_offset():
    parsed = parse_pub_date("Tue, 27 Oct 2026 09:46:00 +0900")

    assert (parsed.year, parsed.month, parsed.day, parsed.hour, parsed.minute) == (
        2026,
        10,
        27,
        9,
        46,
    )
    assert parsed.utcoffset() == timedelta(hours=9)


@pytest.mark.parametrize(
    "value",
    [
        "",
        "garbage",
        "2026-10-27T09:46:00+09:00",
        "Tue, 27 Oct 2026 09:46:00 -0000",
    ],
)
def test_parse_pub_date_rejects_missing_or_unusable_values(value):
    with pytest.raises(ValueError):
        parse_pub_date(value)


def _failing_client(error):
    class Client:
        def get_json(self, url, params=None, headers=None):
            raise error

    return Client()


def _http_error(cls, status: int):
    error = cls(f"{status} https://openapi.naver.com/v1/search/news")
    error.status = status
    return error


def test_fetch_search_news_page_raises_blocked_for_429(settings):
    from pipelines.common.clients.http import Blocked

    with pytest.raises(sc.NewsSearchBlocked):
        sc.fetch_search_news_page(_failing_client(_http_error(Blocked, 429)), "엘앤에프", 1)


def test_fetch_search_news_page_treats_403_as_missing_permission(settings):
    from pipelines.common.clients.http import Blocked
    from pipelines.common.failures import AuthError

    with pytest.raises(AuthError, match="403"):
        sc.fetch_search_news_page(_failing_client(_http_error(Blocked, 403)), "엘앤에프", 1)


def test_fetch_search_news_page_treats_404_as_endpoint_gone(settings):
    from pipelines.common.clients.http import NotFound
    from pipelines.common.failures import EndpointGone

    with pytest.raises(EndpointGone, match="search_collector.py"):
        sc.fetch_search_news_page(_failing_client(_http_error(NotFound, 404)), "엘앤에프", 1)


@pytest.mark.parametrize("status", [400, 500])
def test_fetch_search_news_page_keeps_other_failures_as_item_failures(settings, status):
    from pipelines.common.clients.http import HttpError
    from pipelines.common.failures import NonRetryableError

    with pytest.raises(sc.NewsSearchError) as info:
        sc.fetch_search_news_page(_failing_client(_http_error(HttpError, status)), "엘앤에프", 1)

    assert not isinstance(info.value, (sc.NewsSearchBlocked, NonRetryableError))


def test_fetch_query_hits_returns_raw_items_after_the_cutoff_and_stops_there(settings):
    """정제하지 않은 응답 item 그대로, cutoff 이후 것만 — 정제는 article_from_hit 이 한다."""
    fresh = [_raw(1, NOW - timedelta(hours=1)), _raw(2, NOW - timedelta(hours=2))]
    old = [_raw(3, NOW - timedelta(days=2))]
    client = FakeClient({1: fresh + old, 101: [_raw(4, NOW)]})

    hits = sc.fetch_query_hits(client, "엘앤에프,공급", NOW - timedelta(days=1))

    assert hits == fresh
    assert hits[0]["title"] == "<b>엘앤에프</b> 기사 1"
    assert [c[:2] for c in client.calls] == [("엘앤에프,공급", 1)]
    assert client.calls[0][2] == {"X-Naver-Client-Id": "id", "X-Naver-Client-Secret": "secret"}


def test_fetch_query_hits_reads_up_to_max_pages_when_all_fresh(settings):
    full = [_raw(i, NOW - timedelta(minutes=i)) for i in range(100)]
    client = FakeClient({1: full, 101: full, 201: full, 301: full})

    sc.fetch_query_hits(client, "엘앤에프,특징주", NOW - timedelta(days=1))

    assert [c[1] for c in client.calls] == [1, 101, 201]


def test_fetch_query_hits_keeps_undated_items_and_drops_items_without_a_link(settings):
    page = [_raw(i, NOW - timedelta(minutes=i)) for i in range(1, 98)]
    page.append({**_raw(400, NOW), "link": ""})
    page.append("not-a-dict")
    page.append({**_raw(500, NOW), "pubDate": "garbage"})
    client = FakeClient({1: page, 101: [_raw(200, NOW - timedelta(minutes=5))]})

    hits = sc.fetch_query_hits(client, "엘앤에프,공급", NOW - timedelta(days=1))

    links = [hit["link"] for hit in hits]
    assert "https://n.news.naver.com/a/500" in links
    assert "" not in links and len(hits) == 99
    assert [c[1] for c in client.calls] == [1, 101]


def test_article_from_hit_cleans_the_response_and_tags_the_query_stock():
    query = StockQuery(7, "엘앤에프")
    raw = {
        "title": "<b>엘앤에프</b>, 양극재 &quot;공급&quot;",
        "link": " https://n.news.naver.com/a/1 ",
        "originallink": None,
        "pubDate": "Wed, 09 Sep 2026 10:00:00 +0900",
    }

    assert sc.article_from_hit(raw, query) == {
        "title": '엘앤에프, 양극재 "공급"',
        "link": "https://n.news.naver.com/a/1",
        "originallink": "https://n.news.naver.com/a/1",
        "pubDate": "Wed, 09 Sep 2026 10:00:00 +0900",
        "_query_stock": {"stock_id": 7, "name": "엘앤에프"},
    }
    assert sc.article_from_hit({**raw, "pubDate": ""}, query) is None
    assert sc.article_from_hit({**raw, "pubDate": "garbage"}, query) is None
    assert sc.article_from_hit({**raw, "title": "<b></b>"}, query) is None
    assert sc.article_from_hit({**raw, "title": None}, query) is None
    cleaned = sc.article_from_hit({**raw, "title": "엘앤에프\x00 공급"}, query)
    assert cleaned["title"] == "엘앤에프 공급"


def test_fetch_query_hits_warns_when_page_cap_hides_the_cutoff(settings, caplog):
    full = [_raw(i, NOW - timedelta(minutes=i)) for i in range(100)]
    client = FakeClient({1: full, 101: full, 201: full})

    with caplog.at_level("WARNING"):
        sc.fetch_query_hits(client, "엘앤에프,특징주", NOW - timedelta(days=1), max_pages=2)

    assert "페이지 상한 2" in caplog.text
    assert "엘앤에프,특징주" in caplog.text


def test_fetch_query_hits_does_not_warn_when_it_reaches_the_cutoff_or_runs_out(settings, caplog):
    fresh = [_raw(i, NOW - timedelta(minutes=i)) for i in range(99)]
    old = [_raw(99, NOW - timedelta(days=2))]

    with caplog.at_level("WARNING"):
        sc.fetch_query_hits(
            FakeClient({1: fresh + old}), "가,나", NOW - timedelta(days=1), max_pages=1
        )
        sc.fetch_query_hits(FakeClient({1: fresh}), "가,나", NOW - timedelta(days=1), max_pages=1)

    assert not caplog.records
