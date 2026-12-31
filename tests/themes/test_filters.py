"""filters 단위 테스트 (DB 불필요)."""

from __future__ import annotations

from pipelines.themes.models import Theme, ThemeStock
from pipelines.themes.transformers.filters import (
    drop_large_themes,
    drop_small_themes,
    filter_stocks,
)


def _theme(*companies: tuple[str, str]) -> Theme:
    return Theme(
        name="반도체",
        sources=("naver",),
        stocks=[ThemeStock(name=name, ticker=ticker) for name, ticker in companies],
    )


def test_filter_stocks_keeps_only_matching_ticker_and_name():
    theme = _theme(("삼성전자", "005930"), ("SK하이닉스", "000660"), ("없는회사", "999999"))
    ticker_to_name = {"005930": "삼성전자", "000660": "에스케이하이닉스"}

    [filtered] = filter_stocks([theme], ticker_to_name)

    assert [c.ticker for c in filtered.stocks] == ["005930"]


def test_filter_stocks_with_empty_mapping_drops_everything():
    theme = _theme(("삼성전자", "005930"))

    [filtered] = filter_stocks([theme], {})

    assert filtered.stocks == ()


def _theme_with(name: str, stock_count: int) -> Theme:
    return Theme(
        name=name,
        sources=("judal",),
        stocks=tuple(ThemeStock(ticker=f"{i:06d}", name=f"종목{i}") for i in range(stock_count)),
    )


def test_drop_small_themes_excludes_themes_with_two_or_fewer_stocks() -> None:
    themes = [
        _theme_with("빈 테마", 0),
        _theme_with("CCTV", 2),
        _theme_with("반도체", 3),
        _theme_with("2차전지", 10),
    ]

    assert [t.name for t in drop_small_themes(themes)] == ["반도체", "2차전지"]


def test_drop_large_themes_excludes_themes_with_forty_or_more_stocks() -> None:
    themes = [
        _theme_with("반도체", 3),
        _theme_with("지주사", 39),
        _theme_with("밸류업", 40),
        _theme_with("MSCI Korea", 82),
    ]

    assert [t.name for t in drop_large_themes(themes)] == ["반도체", "지주사"]
