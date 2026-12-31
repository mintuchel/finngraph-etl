from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal


@dataclass(frozen=True)
class ThemeStock:
    """크롤링한 테마 편입 종목. ticker로 stocks와 대조하고 name이 같아야 남긴다."""

    ticker: str
    name: str
    reason: str | None = None


@dataclass(frozen=True)
class Theme:
    name: str
    sources: tuple[str, ...]
    source_theme_id: int | None = None
    description: str = ""
    stocks: tuple[ThemeStock, ...] = ()


@dataclass(frozen=True)
class ConstituentCandle:
    """테마 지수 계산에 들어가는 구성 종목의 하루치 일봉.

    theme_stocks ⋈ stocks ⋈ stock_candles_daily 한 행이다. listed_shares는 비중 계산(직전 종가 ×
    상장주식수)에만 쓰이며 NULL·0이면 그날 제외된다. trade_value(백만 원)는 합산에만 쓰이고 없어도
    참여한다. 필드 순서는 SELECT 컬럼 순서와 같다.
    """

    stock_id: int
    trade_date: date
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    trade_volume: int
    listed_shares: int | None
    trade_value: int | None = None


@dataclass(frozen=True)
class ThemeCandle:
    """테마 지수 일봉. OHLC는 지수값(기준 1000), 거래량·거래대금(백만 원)은 참여 종목 합이다.
    거래대금은 종목 거래대금이 하나도 없는 날(수집 시작 전) None 이다."""

    theme_id: int
    trade_date: date
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    trade_volume: int
    trade_value: int | None = None
