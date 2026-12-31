"""제목 종목 매치 단위 테스트. 개체 사전은 인라인 매처로 대신한다."""

from __future__ import annotations

from pipelines.news.transformers import stock_matches
from pipelines.news.transformers.stock_matches import match_title_stocks
from pipelines.stocks.matcher import MatcherEntry, StockMatcher


def _entry(stock_id: int, name: str) -> MatcherEntry:
    return MatcherEntry(stock_id=stock_id, ticker=str(stock_id), name=name)


BOBCAT = _entry(100, "두산밥캣")
LGES = _entry(300, "LG에너지솔루션")
HYUNDAI = _entry(400, "현대차")
HYNIX = _entry(500, "SK하이닉스")
SK = _entry(600, "SK")

STOCK_MATCHER = StockMatcher(
    {
        "두산밥캣": BOBCAT,
        "LG에너지솔루션": LGES,
        "LG엔솔": LGES,
        "현대차": HYUNDAI,
        "현대자동차": HYUNDAI,
        "SK하이닉스": HYNIX,
        "SK": SK,
    }
)


def _item(title: str, stock_id: int = 100, name: str = "두산밥캣"):
    return {"title": title, "_query_stock": {"stock_id": stock_id, "name": name}}


def test_title_stocks_put_query_stock_first_and_dedupe():
    item = _item("LG엔솔·두산밥캣·현대차 상생 협약, LG에너지솔루션 주도")

    result = match_title_stocks([item], STOCK_MATCHER)

    assert result.kept == [item]
    assert item["_title_stocks"] == [
        {"stock_id": 100, "name": "두산밥캣", "surface": "두산밥캣"},
        {"stock_id": 300, "name": "LG에너지솔루션", "surface": "LG엔솔"},
        {"stock_id": 400, "name": "현대차", "surface": "현대차"},
    ]


def _listing(title: str) -> int:
    item = _item(title)
    match_title_stocks([item], STOCK_MATCHER)
    return item["_title_listing"]


def test_title_listing_counts_stocks_joined_by_separators():
    assert _listing("LG엔솔·두산밥캣·현대차 상생 협약") == 3
    assert _listing("두산밥캣ㆍLG엔솔ㆍ현대차ㆍSK하이닉스 등") == 4
    assert _listing("두산밥캣, LG엔솔, 현대차, SK하이닉스...") == 4
    assert _listing("두산밥캣, LG엔솔·현대차와 배터리 공급 계약") == 3


def test_title_listing_is_broken_by_words_between_stocks():
    assert _listing("두산밥캣 급등…LG엔솔·현대차도 강세") == 2
    assert _listing("두산밥캣, 3분기 실적 발표") == 1
    assert _listing("두산밥캣과 현대차, SK하이닉스에 납품") == 2


def test_title_listing_counts_a_company_once():
    assert _listing("두산밥캣·LG엔솔·LG에너지솔루션 협약") == 2


def test_article_whose_title_lacks_the_query_stock_is_removed():
    item = _item("LG엔솔, 美 공장 증설")

    result = match_title_stocks([item], STOCK_MATCHER)

    assert result.kept == []
    assert result.removed == [item]


def test_query_stock_written_only_as_alias_is_kept_with_title_surface():
    item = _item("LG엔솔, 美 공장 증설", stock_id=300, name="LG에너지솔루션")

    result = match_title_stocks([item], STOCK_MATCHER)

    assert result.kept == [item]
    assert item["_title_stocks"] == [
        {"stock_id": 300, "name": "LG에너지솔루션", "surface": "LG엔솔"}
    ]


def test_query_name_inside_longer_listed_name_is_not_a_mention():
    item = _item("SK하이닉스, HBM 공급", stock_id=600, name="SK")

    result = match_title_stocks([item], STOCK_MATCHER)

    assert result.removed == [item]


def test_match_inside_longer_unknown_name_is_kept_for_llm_to_judge():
    item = _item("현대차, 두산밥캣코리아와 협력", stock_id=400, name="현대차")

    match_title_stocks([item], STOCK_MATCHER)

    assert [c["surface"] for c in item["_title_stocks"]] == ["현대차", "두산밥캣"]


def test_article_without_query_stock_is_removed():
    item = {"title": "두산밥캣 강세"}

    assert match_title_stocks([item], STOCK_MATCHER).removed == [item]


def test_empty_items_do_not_load_matcher(monkeypatch):
    def fail():
        raise AssertionError("개체 사전을 읽음")

    monkeypatch.setattr(stock_matches, "get_stock_matcher", fail)

    result = match_title_stocks([])

    assert (result.kept, result.removed) == ([], [])


def test_default_matcher_is_loaded_lazily(monkeypatch):
    monkeypatch.setattr(stock_matches, "get_stock_matcher", lambda: STOCK_MATCHER)
    item = _item("두산밥캣, LG엔솔에 부품 공급")

    match_title_stocks([item])

    assert [c["stock_id"] for c in item["_title_stocks"]] == [100, 300]
