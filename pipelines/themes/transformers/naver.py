from __future__ import annotations

from typing import Any

from pydantic import BaseModel

from pipelines.themes.models import Theme, ThemeStock

SOURCE = "naver"

BLACKLIST = frozenset(
    {
        "2026 상반기 신규상장",
        "2026 하반기 신규상장",
        "기업인수목적회사(SPAC)",
        "리츠(REITs)",
        "S7(삼성전자/SK하이닉스 등)",
        "S7",
    }
)


class _ThemeItem(BaseModel):
    code: int | None = None
    name: str | None = None


class _StockRow(BaseModel):
    itemCode: str | None = None
    itemName: str | None = None
    sectorDescription: str | None = None


def parse_theme_list(items: list[dict[str, Any]]) -> list[Theme]:
    """테마 목록. 설명·종목은 비어 있고 code(source_theme_id)만 채운다."""
    themes: list[Theme] = []
    seen: set[int] = set()
    for raw in items:
        item = _ThemeItem.model_validate(raw)
        name = (item.name or "").strip()
        if not name or item.code is None or item.code in seen:
            continue
        seen.add(item.code)
        if name in BLACKLIST:
            continue
        themes.append(Theme(name=name, sources=(SOURCE,), source_theme_id=item.code))
    return themes


def parse_description(info: dict[str, Any]) -> str:
    return str(info.get("categoryInfo") or "").strip()


def parse_stocks(rows: list[dict[str, Any]]) -> tuple[ThemeStock, ...]:
    stocks: list[ThemeStock] = []
    seen: set[str] = set()
    for raw in rows:
        row = _StockRow.model_validate(raw)
        ticker = (row.itemCode or "").strip()
        name = (row.itemName or "").strip()
        if not ticker or not name or ticker in seen:
            continue
        seen.add(ticker)
        stocks.append(
            ThemeStock(
                ticker=ticker, name=name, reason=(row.sectorDescription or "").strip() or None
            )
        )
    return tuple(stocks)
