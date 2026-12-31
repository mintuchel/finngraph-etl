"""삼중항 엔티티 추출(사전 매치) 단위 테스트 (LLM 호출 없음)."""

from __future__ import annotations

import pytest

pytest.importorskip(
    "pipelines.triples.ontology.predicate_dict",
    reason="비공개 ontology가 없는 체크아웃(CI)에서는 스킵",
)

from pipelines.stocks.matcher import MatcherEntry, StockMatcher  # noqa: E402


def _entry(stock_id: int, name: str) -> MatcherEntry:
    return MatcherEntry(stock_id=stock_id, ticker=str(stock_id), name=name)


SAMSUNG = _entry(1, "삼성전자")
STOCK_MATCHER = StockMatcher(
    {"삼성전자": SAMSUNG, "삼전": SAMSUNG, "구글": _entry(2, "알파벳A"), "대상": _entry(3, "대상")}
)


def test_extract_mentions_return_every_dictionary_hit_once_in_article_order():
    from pipelines.triples.nodes.entity_extractor import extract_mentions

    mentions = extract_mentions(
        "삼전은 구글에 투자했다. 임직원 대상으로 설명회를 열었다. 삼전은 채용한다.", STOCK_MATCHER
    )

    assert [(m.text, m.stock_id, m.name) for m in mentions] == [
        ("삼전", 1, "삼성전자"),
        ("구글", 2, "알파벳A"),
        ("대상", 3, "대상"),
    ]
