"""크롤링한 테마·편입 종목을 걸러낸다. DB에 의존하지 않는다."""

from __future__ import annotations

from dataclasses import replace

from pipelines.common.logging import get_logger
from pipelines.themes.models import Theme

logger = get_logger(__name__)

MIN_THEME_STOCKS = 3

MAX_THEME_STOCKS = 40


def drop_small_themes(themes: list[Theme]) -> list[Theme]:
    kept = [t for t in themes if len(t.stocks) >= MIN_THEME_STOCKS]
    dropped = [t for t in themes if len(t.stocks) < MIN_THEME_STOCKS]
    if dropped:
        logger.info(
            "종목 %d개 미만 테마 %d개 제외: %s",
            MIN_THEME_STOCKS,
            len(dropped),
            ", ".join(f"{t.name}({len(t.stocks)})" for t in dropped),
        )
    return kept


def drop_large_themes(themes: list[Theme]) -> list[Theme]:
    kept = [t for t in themes if len(t.stocks) < MAX_THEME_STOCKS]
    dropped = [t for t in themes if len(t.stocks) >= MAX_THEME_STOCKS]
    if dropped:
        logger.info(
            "종목 %d개 이상 테마 %d개 제외: %s",
            MAX_THEME_STOCKS,
            len(dropped),
            ", ".join(f"{t.name}({len(t.stocks)})" for t in dropped),
        )
    return kept


def filter_stocks(themes: list[Theme], ticker_to_name: dict[str, str]) -> list[Theme]:
    """stocks에 없거나 종목명이 다른 편입 종목을 제외한다.

    ticker_to_name: stocks의 티커→종목명. 여기 없는 티커는 상장폐지·우선주·오타로 본다.
    """
    result = []
    for theme in themes:
        resolved = []
        for s in theme.stocks:
            name = ticker_to_name.get(s.ticker)
            if name is None:
                logger.warning("편입 종목 제외 [%s] %s: stocks에 없음", theme.name, s.ticker)
                continue
            if s.name != name:
                logger.warning(
                    "편입 종목 제외 [%s] %s: 종목명 불일치 (크롤링=%s, stocks=%s)",
                    theme.name,
                    s.ticker,
                    s.name,
                    name,
                )
                continue
            resolved.append(s)
        result.append(replace(theme, stocks=tuple(resolved)))
    return result
