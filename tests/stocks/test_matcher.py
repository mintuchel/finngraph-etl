"""종목 개체 사전 매처 단위 테스트 (DB 없이 인라인 사전)."""

from __future__ import annotations

import pytest

from pipelines.common.failures import UpstreamDataMissing
from pipelines.stocks import matcher as stock_matcher_module
from pipelines.stocks.matcher import MatcherEntry, StockMatcher, build_entries

SAMSUNG = MatcherEntry(stock_id=11, ticker="005930", name="삼성전자")
KIA = MatcherEntry(stock_id=12, ticker="000270", name="기아")
HYNIX = MatcherEntry(stock_id=13, ticker="000660", name="SK하이닉스")

ENTRIES = {
    "삼성전자": SAMSUNG,
    "삼전": SAMSUNG,
    "기아": KIA,
    "기아차": KIA,
    "SK하이닉스": HYNIX,
    "하이닉스": HYNIX,
}


@pytest.fixture(autouse=True)
def _fresh_cache():
    stock_matcher_module.reset_stock_matcher()
    yield
    stock_matcher_module.reset_stock_matcher()


@pytest.fixture
def stock_matcher() -> StockMatcher:
    return StockMatcher(ENTRIES)


def test_extract_returns_article_spelling_span_and_ids(stock_matcher):
    text = "삼전은 SK하이닉스에 공급한다"

    matches = stock_matcher.extract(text)

    assert [(m.text, m.entry.name, m.entry.stock_id) for m in matches] == [
        ("삼전", "삼성전자", 11),
        ("SK하이닉스", "SK하이닉스", 13),
    ]
    assert [text[m.start : m.end] for m in matches] == ["삼전", "SK하이닉스"]
    assert matches[1].entry.ticker == "000660"


def test_extract_prefers_longest_alias(stock_matcher):
    assert [m.text for m in stock_matcher.extract("기아차 리콜")] == ["기아차"]


def test_build_entries_keeps_first_row_and_drops_short_aliases():
    rows = [
        ("삼성전자", 11, "005930", "삼성전자"),
        ("삼성전자", 99, "999999", "가짜"),
        ("삼", 11, "005930", "삼성전자"),
        ("삼전", 11, "005930", "삼성전자"),
    ]

    entries = build_entries(rows)

    assert entries == {"삼성전자": SAMSUNG, "삼전": SAMSUNG}


def test_get_stock_matcher_raises_on_empty_dictionary(monkeypatch):
    monkeypatch.setattr(stock_matcher_module, "_load_entries_from_db", lambda: {})

    with pytest.raises(UpstreamDataMissing, match="사전"):
        stock_matcher_module.get_stock_matcher()


def test_get_stock_matcher_is_cached(monkeypatch):
    calls = []

    def load():
        calls.append(1)
        return ENTRIES

    monkeypatch.setattr(stock_matcher_module, "_load_entries_from_db", load)

    assert stock_matcher_module.get_stock_matcher() is stock_matcher_module.get_stock_matcher()
    assert len(calls) == 1
