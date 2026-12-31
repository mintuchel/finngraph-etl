"""주달 HTML 파싱.

테마·종목 모두 `th.table-success.text-start` 한 칸에 이름(a/b)·설명(button 툴팁)이 있다.
"""

from __future__ import annotations

import html
import re

from bs4 import BeautifulSoup, Tag

from pipelines.themes.models import Theme, ThemeStock

SOURCE = "judal"

BLACKLIST = frozenset(
    {"코스닥 퇴출기준", "지방코스닥기업", "상장폐지 위험종목", "ETF", "ETN", "스팩"}
)
MARKETS = ("KOSPI", "KOSDAQ")

_THEME_IDX = re.compile(r"themeIdx=(\d+)")
_TICKER = re.compile(r"^[0-9A-Z]{6}$")


def _cells(text: str) -> list[Tag]:
    return BeautifulSoup(text, "lxml").find_all("th", class_="table-success text-start")


def _tooltip(cell: Tag) -> str | None:
    """button의 title / data-bs-title / data-bs-original-title 중 있는 것. 없으면 None."""
    button = cell.find("button")
    if not button:
        return None
    raw = (
        button.get("title")
        or button.get("data-bs-title")
        or button.get("data-bs-original-title")
        or ""
    )
    return str(raw) or None


def parse_theme_list(text: str) -> list[Theme]:
    """테마 목록. 종목은 비어 있고 themeIdx(source_theme_id)·설명만 채운다. themeIdx가 없는 행은
    종목을 받을 수 없어 건너뛴다."""
    themes: list[Theme] = []
    for cell in _cells(text):
        a_tag = cell.find("a")
        if not a_tag:
            continue
        b_tag = a_tag.find("b")
        name = (b_tag.text if b_tag else a_tag.text).strip()
        if not name or name in BLACKLIST:
            continue
        match = _THEME_IDX.search(str(a_tag.get("href", "")))
        if not match:
            continue

        description = ""
        if raw := _tooltip(cell):
            clean = BeautifulSoup(html.unescape(raw), "lxml").get_text(separator=" ")
            description = re.sub(r"\s+", " ", clean).strip()

        themes.append(
            Theme(
                name=name,
                sources=(SOURCE,),
                source_theme_id=int(match.group(1)),
                description=description,
            )
        )
    return themes


def parse_stocks(text: str) -> tuple[ThemeStock, ...]:
    """종목 칸의 span은 "KOSPI 005930" 꼴이다. KOSPI·KOSDAQ이 아닌 시장은 제외한다."""
    stocks: list[ThemeStock] = []
    for cell in _cells(text):
        b_tag = cell.find("b")
        name = b_tag.get_text(strip=True) if b_tag else ""
        span = cell.find("span")
        info = span.get_text(strip=True) if span else ""

        market = ticker = None
        for part in info.split():
            if part in MARKETS:
                market = part
            elif _TICKER.match(part):
                ticker = part
        if not name or not ticker or market is None:
            continue

        stocks.append(ThemeStock(ticker=ticker, name=name, reason=_tooltip(cell)))
    return tuple(stocks)
