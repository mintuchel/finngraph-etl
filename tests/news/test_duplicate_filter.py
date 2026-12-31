"""중복 필터 — 배치 내 URL 중복 제거와 제목 유사 중복 제거."""

from __future__ import annotations

from pipelines.news.transformers.filters.duplicate_filter import (
    remove_duplicate_by_url,
    remove_similar_titles,
)
from pipelines.news.transformers.title_tokens import title_tokens
from pipelines.news.utils.article_fields import parse_pub_date, url_hash
from pipelines.stocks.matcher import MatcherEntry, StockMatcher

STOCK_MATCHER = StockMatcher(
    {
        alias: MatcherEntry(stock_id=stock_id, ticker=str(stock_id), name=name)
        for stock_id, (name, *aliases) in enumerate(
            [
                ("삼성전자", "삼전"),
                ("SK하이닉스", "닉스"),
                ("카카오",),
                ("삼성SDI",),
                ("LG에너지솔루션", "LG엔솔"),
                ("두산에너빌리티",),
            ],
            100,
        )
        for alias in (name, *aliases)
    }
)


def _tokens(title: str) -> list[str]:
    return title_tokens(title, STOCK_MATCHER)


def _item(link: str, title: str, stock_id: int, name: str) -> dict:
    return {
        "title": title,
        "link": link,
        "originallink": link,
        "_query_stock": {"stock_id": stock_id, "name": name},
    }


def test_url_hash_is_the_md5_of_the_url():
    assert url_hash("https://a.com/1").hex == "ac492bdca2877f35bebe69f932f7d446"


def test_url_duplicate_keeps_first_copy_of_the_exact_same_url():
    first = _item("https://a.com/1", "삼성전자·SK하이닉스 HBM 공급", 100, "삼성전자")
    second = _item("https://a.com/1", "삼성전자·SK하이닉스 HBM 공급", 200, "SK하이닉스")

    unique, removed = remove_duplicate_by_url([first, second])

    assert unique == [first]
    assert [r["removed_item"] for r in removed] == [second]


def test_url_duplicate_matches_link_or_originallink():
    first = {
        **_item("https://n.news.naver.com/1", "t", 100, "삼성전자"),
        "originallink": "https://a.com/x",
    }
    second = {
        **_item("https://n.news.naver.com/2", "t", 200, "SK하이닉스"),
        "originallink": "https://a.com/x",
    }

    unique, removed = remove_duplicate_by_url([first, second])

    assert unique == [first] and [r["removed_item"] for r in removed] == [second]


def test_url_duplicate_does_not_merge_articles_that_differ_only_in_query():
    a = _item("https://www.newsq.co.kr/news/articleView.html?idxno=1", "a", 100, "삼성전자")
    b = _item("https://www.newsq.co.kr/news/articleView.html?idxno=2", "b", 100, "삼성전자")

    unique, removed = remove_duplicate_by_url([a, b])

    assert unique == [a, b] and removed == []


def test_url_duplicate_ignores_surrounding_whitespace_only():
    a = _item("https://a.com/1", "a", 100, "삼성전자")
    padded = _item(" https://a.com/1 ", "a", 100, "삼성전자")
    slashed = _item("https://a.com/1/", "a", 100, "삼성전자")

    unique, removed = remove_duplicate_by_url([a, padded, slashed])

    assert unique == [a, slashed] and [r["removed_item"] for r in removed] == [padded]


def _dated(title: str, pub: str, stock_id: int = 100, name: str = "카카오", link: str = "") -> dict:
    stock = {"stock_id": stock_id, "name": name}
    return {
        "title": title,
        "link": link or f"https://a.com/{title}",
        "pubDate": pub,
        "_query_stock": stock,
        "_title_stocks": [{**stock, "surface": name}],
        "_title_tokens": _tokens(title),
    }


MON_10 = "Mon, 09 Nov 2026 10:00:00 +0900"
MON_12 = "Mon, 09 Nov 2026 12:00:00 +0900"
WED_12 = "Wed, 11 Nov 2026 12:00:00 +0900"


def test_title_tokens_keep_stock_surfaces_whole_and_drop_particles():
    assert _tokens("LG엔솔·삼성SDI, 美 ESS 수주에 강세") == [
        "lg엔솔",
        "삼성sdi",
        "ess",
        "수주",
        "강세",
    ]
    assert _tokens("LG에너지솔루션이 ESS를 수주했다") == ["lg에너지솔루션", "ess", "수주"]
    assert _tokens("반도체 훈풍에 삼성전자 강세") == ["반도체", "훈풍", "삼성전자", "강세"]
    assert _tokens("…") == []


def test_similar_titles_ignore_word_order_and_particles():
    early = _dated("삼성전자, 역대 최대 30조원 배당…이재용 회장 4488억원 수령", MON_10)
    late = _dated("이재용 회장 4488억 수령…삼성전자가 30조 배당을 풀었다", MON_12)

    kept, removed = remove_similar_titles([early, late], [], 0.5, 1)

    assert kept == [early]
    assert [entry["removed_item"] for entry in removed] == [late]


def test_similar_titles_keep_the_earliest_in_batch():
    late = _dated("카카오모빌리티, 엔비디아와 레벨4 자율주행 개발", MON_12)
    early = _dated("카카오모빌리티, 엔비디아와 레벨4 자율주행 기술협력 MOU 체결", MON_10)
    other = _dated("카카오, 3분기 영업이익 2000억", MON_12)

    kept, removed = remove_similar_titles([late, early, other], [], 0.5, 1)

    assert kept == [early, other]
    assert [entry["removed_item"] for entry in removed] == [late]
    assert removed[0]["matched_item"] is early
    assert removed[0]["similarity"] >= 0.5


def test_similar_titles_below_threshold_are_kept():
    a = _dated("삼성전자, 美 반도체 훈풍에 장 초반 강세", MON_10)
    b = _dated("삼성전자, 30조원 배당 발표에 강세", MON_12)

    kept, removed = remove_similar_titles([a, b], [], 0.5, 1)

    assert kept == [a, b]
    assert removed == []


def test_similar_titles_outside_window_are_kept():
    a = _dated("두산에너빌리티, 체코 원전 기자재 분야 현지 협력 확대", MON_10)
    b = _dated(
        "두산에너빌리티, 체코 원전 기자재 분야 현지 협력 확대", WED_12, link="https://b.com/1"
    )

    kept, _ = remove_similar_titles([a, b], [], 0.5, 1)
    assert kept == [a, b]

    kept, removed = remove_similar_titles([a, b], [], 0.5, 3)
    assert kept == [a]
    assert len(removed) == 1


def test_similar_titles_drop_copies_of_stored_titles_within_window():
    item = _dated("BMW, 삼성SDI·LG엔솔과 배터리 공급 계약…유럽·미국 생산기지 활용", MON_12)
    stored_title = "BMW, 삼성SDI·LG엔솔과 배터리 공급 계약…유럽·미국 생산거점 활용"

    kept, removed = remove_similar_titles(
        [item], [(stored_title, parse_pub_date(MON_10), _tokens(stored_title))], 0.5, 1
    )
    assert kept == []
    assert removed[0]["matched_title"] == stored_title
    assert "matched_item" not in removed[0]

    kept, _ = remove_similar_titles(
        [item], [(stored_title, parse_pub_date(WED_12), _tokens(stored_title))], 0.5, 1
    )
    assert kept == [item]


def test_similar_titles_keep_untitled_items_without_comparing():
    a = _dated("…", MON_10)
    b = _dated("…", MON_12, link="https://b.com/2")

    kept, removed = remove_similar_titles([a, b], [], 0.5, 1)

    assert kept == [a, b]
    assert removed == []
