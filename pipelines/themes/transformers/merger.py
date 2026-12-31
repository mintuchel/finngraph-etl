"""같은 테마로 판정된 것들을 하나로 합친다.

DB에 의존하지 않는다. 기존 테마 목록은 호출자(jobs/merge_themes.py)가 넘긴다.
Theme이 불변이라 합친 결과는 새 객체로 돌려준다.
"""

from __future__ import annotations

from dataclasses import replace

from pipelines.common.logging import get_logger
from pipelines.themes.models import Theme, ThemeStock
from pipelines.themes.transformers.duplicate_matcher import find_duplicate_name

logger = get_logger(__name__)


def _merge_reason(kept: str | None, incoming: str | None) -> str | None:
    """두 소스(judal, naver)의 편입 사유 중 더 긴 쪽을 택한다. 길이가 같으면 채택된(kept) 쪽.

    이어붙이지 않는 이유: 같은 종목의 사유는 소스마다 같은 내용을 상세도만 달리 설명하는 경우가
    대부분이라, 합치면 중복 문장이 된다.
    """
    return max((kept or "").strip(), (incoming or "").strip(), key=len) or None


def _merge_stocks(
    kept: tuple[ThemeStock, ...], incoming: tuple[ThemeStock, ...]
) -> tuple[ThemeStock, ...]:
    """종목을 티커 기준 합집합으로. 겹치는 종목은 사유만 보강한다."""
    merged = list(kept)
    index = {s.ticker: i for i, s in enumerate(merged)}
    for stock in incoming:
        i = index.get(stock.ticker)
        if i is None:
            index[stock.ticker] = len(merged)
            merged.append(stock)
            continue
        reason = _merge_reason(merged[i].reason, stock.reason)
        if reason != merged[i].reason:
            merged[i] = replace(merged[i], reason=reason)
    return tuple(merged)


def _merge(kept: Theme, dropped: Theme) -> Theme:
    sources = kept.sources + tuple(s for s in dropped.sources if s not in kept.sources)
    return replace(kept, sources=sources, stocks=_merge_stocks(kept.stocks, dropped.stocks))


def merge_batch(themes: list[Theme]) -> list[Theme]:
    """배치 안의 중복 테마를 합친다. 먼저 온 테마(소스 우선순위)가 남는다."""
    accepted: dict[str, Theme] = {}
    accepted_stocks: dict[str, set[str]] = {}

    for theme in themes:
        candidate_stocks = {s.ticker for s in theme.stocks}
        dup_name = find_duplicate_name(theme, candidate_stocks, accepted_stocks)

        if dup_name is None:
            accepted[theme.name] = theme
            accepted_stocks[theme.name] = candidate_stocks
            continue

        accepted[dup_name] = _merge(accepted[dup_name], theme)
        accepted_stocks[dup_name] |= candidate_stocks
        logger.info("테마 병합 %s → %s (배치 내 중복)", theme.name, dup_name)

    result = list(accepted.values())
    logger.info("배치 내 중복 제거: %d → %d개", len(themes), len(result))
    return result


def merge_existing(themes: list[Theme], existing: dict[str, set[str]]) -> list[Theme]:
    """기존 DB 테마와 같은 테마는 DB 쪽 이름으로 맞춘다. 같은 이름으로 모이면 다시 합친다."""
    aligned: dict[str, Theme] = {}
    renamed = 0

    for theme in themes:
        candidate_stocks = {s.ticker for s in theme.stocks}
        dup_name = find_duplicate_name(theme, candidate_stocks, existing)

        if dup_name is not None and dup_name != theme.name:
            logger.info("테마 이름 맞춤 %s → %s (기존 DB 테마)", theme.name, dup_name)
            theme = replace(theme, name=dup_name)
            renamed += 1

        already = aligned.get(theme.name)
        if already is None:
            aligned[theme.name] = theme
            continue

        aligned[theme.name] = _merge(already, theme)
        logger.info("테마 병합 %s (같은 기존 테마로 맞춰짐)", theme.name)

    result = list(aligned.values())
    logger.info(
        "기존 테마 대조: %d개 중 이름 맞춤 %d, 최종 %d개 (DB 테마 %d개)",
        len(themes),
        renamed,
        len(result),
        len(existing),
    )
    return result
