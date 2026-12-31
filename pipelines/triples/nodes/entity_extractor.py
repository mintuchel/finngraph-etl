from __future__ import annotations

from collections.abc import Iterable

from pipelines.stocks.matcher import StockMatcher, get_stock_matcher
from pipelines.triples.models import Entity, Mention


def extract_mentions(text: str, stock_matcher: StockMatcher | None = None) -> list[Mention]:
    """텍스트(제목 + 본문)에서 종목 사전에 걸린 표기 전부. LLM 없음.

    표기 기준으로 중복을 지우고 등장 순서다.

    사전 매치는 오탐을 품는다('대상', 'SK하이닉스' 안의 'SK') — 어느 것이 실제로 그 회사인지는
    다음 단계(entity_filter)가 정한다.
    """
    if stock_matcher is None:
        stock_matcher = get_stock_matcher()
    seen: set[str] = set()
    mentions: list[Mention] = []
    for match in stock_matcher.extract(text):
        if match.text in seen:
            continue
        seen.add(match.text)
        mentions.append(
            Mention(text=match.text, stock_id=match.entry.stock_id, name=match.entry.name)
        )
    return mentions


def to_entities(mentions: Iterable[Mention]) -> list[Entity]:
    return [Entity(text=m.text, stock_id=m.stock_id) for m in mentions]
