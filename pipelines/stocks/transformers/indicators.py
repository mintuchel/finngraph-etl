from __future__ import annotations

from decimal import Decimal

from pydantic import BaseModel

from pipelines.stocks.models import StockIndicators

_SCALE = Decimal("0.0001")
_OVERFLOW_GUARD = Decimal("10000000")


class _NaverDetail(BaseModel):
    """종목 상세에서만 오는 투자지표만 읽는다. 시세(OHLC·거래량)와 등락률·시총은 폴링 시세
    (transformers.quotes)가 맡는다."""

    per: Decimal | None = None
    eps: Decimal | None = None
    pbr: Decimal | None = None
    bps: Decimal | None = None
    week52HighPrice: Decimal | None = None
    week52LowPrice: Decimal | None = None
    dividendAmount: Decimal | None = None
    dividendRate: Decimal | None = None
    listedStockCnt: int | None = None


def _scaled(value: Decimal | None) -> Decimal | None:
    return value.quantize(_SCALE) if value is not None else None


def _roe(eps: Decimal | None, bps: Decimal | None) -> Decimal | None:
    if eps is None or bps is None or bps <= 0:
        return None
    roe = (eps / bps * 100).quantize(_SCALE)
    return roe if abs(roe) < _OVERFLOW_GUARD else None


def to_indicators(detail: dict, ticker: str) -> StockIndicators:
    """최신 투자지표. 적자 PER·무배당은 원본대로 NULL로 두고, ROE는 EPS/BPS로 계산한다."""
    d = _NaverDetail.model_validate(detail)
    return StockIndicators(
        ticker=ticker,
        per=_scaled(d.per),
        eps=_scaled(d.eps),
        pbr=_scaled(d.pbr),
        bps=_scaled(d.bps),
        roe=_roe(d.eps, d.bps),
        week52_high=_scaled(d.week52HighPrice),
        week52_low=_scaled(d.week52LowPrice),
        dps=_scaled(d.dividendAmount),
        div=_scaled(d.dividendRate),
        listed_shares=d.listedStockCnt,
    )
