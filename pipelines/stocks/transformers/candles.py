from __future__ import annotations

import re
from datetime import date, datetime, timedelta
from decimal import Decimal

from pipelines.stocks.models import DailyCandle

_ROW = re.compile(
    r'\[\s*"(\d{8})"\s*,\s*([-\d.]+)\s*,\s*([-\d.]+)\s*,\s*([-\d.]+)\s*,\s*([-\d.]+)\s*,\s*(\d+)'
)


def parse_sise(text: str, ticker: str) -> list[DailyCandle]:
    return [
        DailyCandle(
            ticker=ticker,
            trade_date=datetime.strptime(day, "%Y%m%d").date(),
            open=Decimal(o),
            high=Decimal(h),
            low=Decimal(low),
            close=Decimal(c),
            trade_volume=int(v),
        )
        for day, o, h, low, c, v in _ROW.findall(text)
    ]


def parse_trading_days(text: str) -> list[date]:
    return [candle.trade_date for candle in parse_sise(text, "")]


def default_start(end: date, years: int = 2) -> date:
    """백필 기본 시작일. end의 years년 전 같은 날."""
    try:
        return end.replace(year=end.year - years)
    except ValueError:
        return end.replace(year=end.year - years, day=28)


PERIODS = ("W", "M")


def latest_period_start(latest: dict[str, date]) -> date | None:
    """주봉·월봉 중 더 뒤처진 쪽의 최신 base_date. 한쪽이라도 없으면 None."""
    if any(period not in latest for period in PERIODS):
        return None
    return min(latest[period] for period in PERIODS)


def floor_period_start(day: date, period: str) -> date:
    """기간봉 키(base_date)는 달력 기준 시작일이다. 주=월요일, 월=1일."""
    if period == "W":
        return day - timedelta(days=day.weekday())
    if period == "M":
        return day.replace(day=1)
    raise ValueError(f"알 수 없는 period: {period}")
