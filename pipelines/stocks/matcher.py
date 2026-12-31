"""종목 개체 사전 매처 — 제목·본문의 표기를 stocks.id 로 잇는다. 뉴스·삼중항이 같이 쓴다.

사전은 stocks.name(괄호 묶음 제거)을 먼저 넣고 stock_aliases 의 별칭을 뒤에 더한다 — 같은 표기가
겹치면 종목명이 이긴다. 프로세스당 한 번 읽어 FlashText 로 매칭한다. Airflow 태스크는 런마다 새
프로세스라 사전이 바뀌면 다음 런에 반영된다.

경계 동작은 FlashText 기본값 그대로다 — 한글은 단어 경계로 보지 않아 '삼전동' 안의 '삼전'도
잡힌다. 오탐 정리는 소비자(LLM 관련성·엔티티 필터) 몫이다.
"""

from __future__ import annotations

from dataclasses import dataclass
from functools import cache

from flashtext import KeywordProcessor

from pipelines.common.clients.postgres import connection
from pipelines.common.failures import UpstreamDataMissing
from pipelines.stocks.repositories.stock_aliases import select_matcher_rows

MIN_ALIAS_LENGTH = 2


@dataclass(frozen=True)
class MatcherEntry:
    """표기가 가리키는 종목. name 은 stocks.name(괄호 묶음 제거)이다."""

    stock_id: int
    ticker: str
    name: str


@dataclass(frozen=True)
class StockMatch:
    """매치 1건. text 는 본문에 적힌 그대로의 표기, start·end 는 그 위치다."""

    text: str
    start: int
    end: int
    entry: MatcherEntry


class StockMatcher:
    def __init__(self, entries: dict[str, MatcherEntry]):
        self._processor = KeywordProcessor(case_sensitive=True)
        for alias, entry in entries.items():
            self._processor.add_keyword(alias, entry)

    def extract(self, text: str) -> list[StockMatch]:
        """본문의 종목 표기를 등장 순서대로 돌려준다. 겹치면 FlashText 최장 일치다."""
        return [
            StockMatch(text=text[start:end], start=start, end=end, entry=entry)
            for entry, start, end in self._processor.extract_keywords(text, span_info=True)
        ]


def build_entries(rows: list[tuple[str, int, str, str]]) -> dict[str, MatcherEntry]:
    """(alias, stock_id, ticker, name) 행을 별칭 → 종목 사전으로 만든다.

    먼저 온 행이 이긴다 — select_matcher_rows 가 stocks.name 을 앞에 두므로 종목명이 별칭보다
    우선한다. 2자 미만 표기는 넣지 않는다.
    """
    entries: dict[str, MatcherEntry] = {}
    for alias, stock_id, ticker, name in rows:
        alias = (alias or "").strip()
        if len(alias) < MIN_ALIAS_LENGTH or alias in entries:
            continue
        entries[alias] = MatcherEntry(stock_id=int(stock_id), ticker=ticker, name=name)
    return entries


def load_entries(conn) -> dict[str, MatcherEntry]:
    return build_entries(select_matcher_rows(conn))


def _load_entries_from_db() -> dict[str, MatcherEntry]:
    with connection() as conn:
        return load_entries(conn)


@cache
def get_stock_matcher() -> StockMatcher:
    """프로세스당 한 번 사전을 읽어 매처를 만든다. 사전이 비어 있으면 예외 — 빈 매처로 돌면
    수집이 모든 기사를 조용히 버린다."""
    entries = _load_entries_from_db()
    if not entries:
        raise UpstreamDataMissing("종목 사전이 비어 있음 — stocks_kr_master_sync 를 먼저 실행")
    return StockMatcher(entries)


def reset_stock_matcher() -> None:
    """캐시된 매처를 버린다 (테스트·장기 실행 프로세스용)."""
    get_stock_matcher.cache_clear()
