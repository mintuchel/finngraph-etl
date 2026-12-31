"""네이버 폴링 시세 → 당일 일봉(DailyCandle)과 stocks 당일 값(StockQuote)."""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal

from pydantic import BaseModel

from pipelines.stocks.models import DailyCandle, StockQuote

_SCALE = Decimal("0.0001")
_MILLION = 1_000_000


class _NaverQuote(BaseModel):
    """폴링 응답 datas[] 한 원소. 표시용 문자열("1,233,000")이 아니라 *Raw 필드를 읽는다."""

    itemCode: str
    localTradedAt: str
    openPriceRaw: Decimal
    highPriceRaw: Decimal
    lowPriceRaw: Decimal
    closePriceRaw: Decimal
    accumulatedTradingVolumeRaw: int
    accumulatedTradingValueRaw: int | None = None
    fluctuationsRatioRaw: Decimal | None = None
    marketValueFullRaw: int | None = None


def _scaled(value: Decimal) -> Decimal:
    return value.quantize(_SCALE)


def trade_date_of(local_traded_at: str) -> date:
    """localTradedAt 의 날짜. 장 시작 전 실행이면 전 거래일이 온다 — 그 봉을 다시 쓰면 된다."""
    return datetime.fromisoformat(local_traded_at).date()


def to_candle(data: dict, ticker: str) -> DailyCandle | None:
    """당일 일봉. 장중에는 종가 자리에 현재가가 들어가고, 다음 실행이 덮어쓴다.

    거래정지 종목은 체결이 없어 시가·고가·저가가 0으로 온다. 이날 봉은 만들지 않는다.
    거래대금(원)은 백만 원 단위로 내림해 넣는다. 장중에는 그 시점까지의 누적이다.
    """
    d = _NaverQuote.model_validate(data)
    if d.openPriceRaw <= 0:
        return None
    return DailyCandle(
        ticker=ticker,
        trade_date=trade_date_of(d.localTradedAt),
        open=_scaled(d.openPriceRaw),
        high=_scaled(d.highPriceRaw),
        low=_scaled(d.lowPriceRaw),
        close=_scaled(d.closePriceRaw),
        trade_volume=d.accumulatedTradingVolumeRaw,
        trade_value=(
            d.accumulatedTradingValueRaw // _MILLION
            if d.accumulatedTradingValueRaw is not None
            else None
        ),
    )


def to_quote(data: dict, ticker: str) -> StockQuote:
    """stocks 의 당일 값. 거래정지라도 등락률·시총은 온다."""
    d = _NaverQuote.model_validate(data)
    return StockQuote(
        ticker=ticker,
        change_rate=_scaled(d.fluctuationsRatioRaw) if d.fluctuationsRatioRaw is not None else None,
        market_cap=d.marketValueFullRaw,
    )
