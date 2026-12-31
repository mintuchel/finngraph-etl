"""제목·본문 × 종목 개체 사전 — 검색 종목 언급 확인과 판정할 종목 목록 (LLM 없음).

제목 매치(match_title_stocks)는 제목만 본다. 제목에 나온 종목은 대개 기사의 주인공이라,
스니펫까지 보는 것보다 판정 대상의 오탐이 적다. 스니펫에만 검색 종목이 나오는 기사는 버린다.

검색 종목 언급은 문자열이 아니라 종목으로 본다 — 매치 중 검색 종목과 같은 stock_id 가 있어야
남긴다. 약칭('LG엔솔')으로만 적힌 제목도 통과하고, 다른 상장사 이름의 일부('SK하이닉스' 안의
'SK')는 최장 일치라 언급으로 치지 않는다.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

from pipelines.stocks.matcher import StockMatch, StockMatcher, get_stock_matcher

LISTING_SEPARATOR_PATTERN = re.compile(r"\s*[·ㆍ・,/]\s*")


@dataclass
class TitleMatchResult:
    kept: list[dict[str, Any]] = field(default_factory=list)
    removed: list[dict[str, Any]] = field(default_factory=list)


def longest_listing(title: str, matches: list[StockMatch]) -> int:
    """제목에서 구분자(가운뎃점·쉼표·빗금)만 사이에 두고 이어진 기업 수의 최댓값.

    "삼성전자·LG전자·셀트리온 등"은 3, "두산밥캣, 3분기 실적"은 1 이다. 같은 기업의 다른 표기는
    한 기업으로 센다. 제목 필터가 이 수로 여러 종목을 모은 기사를 가린다.
    """

    longest = 0
    listed: set[int] = set()
    previous: StockMatch | None = None
    for match in matches:
        joined = previous is not None and LISTING_SEPARATOR_PATTERN.fullmatch(
            title[previous.end : match.start]
        )
        if not joined:
            listed = set()
        listed.add(match.entry.stock_id)
        longest = max(longest, len(listed))
        previous = match

    return longest


def _title_companies(matches: list[StockMatch]) -> dict[int, dict[str, Any]]:
    """매치를 기업 단위로 합친다. 같은 기업은 처음 나온 표기 하나, 등장 순서를 지킨다."""

    companies: dict[int, dict[str, Any]] = {}
    for match in matches:
        companies.setdefault(
            match.entry.stock_id,
            {"stock_id": match.entry.stock_id, "name": match.entry.name, "surface": match.text},
        )
    return companies


def match_title_stocks(
    items: list[dict[str, Any]], stock_matcher: StockMatcher | None = None
) -> TitleMatchResult:
    """제목에 검색 종목이 나온 기사만 남기고 `_title_stocks` 와 `_title_listing` 을 붙인다.

    `_title_stocks` 는 검색 종목이 첫 번째이고, 나머지는 제목 등장 순서다. 같은 기업은 처음
    나온 표기 하나로 합친다. `_title_listing` 은 제목에 나열된 기업 수(longest_listing)다.
    기사가 없으면 사전을 읽지 않는다.
    """

    result = TitleMatchResult()
    if not items:
        return result

    if stock_matcher is None:
        stock_matcher = get_stock_matcher()

    for item in items:
        query_stock_item = item.get("_query_stock")
        if not query_stock_item:
            result.removed.append(item)
            continue

        query_stock_id = int(query_stock_item["stock_id"])
        title = item.get("title", "")
        matches = stock_matcher.extract(title)
        companies = _title_companies(matches)
        query = companies.pop(query_stock_id, None)
        if query is None:
            result.removed.append(item)
            continue

        item["_title_stocks"] = [query, *companies.values()]
        item["_title_listing"] = longest_listing(title, matches)
        result.kept.append(item)

    return result
