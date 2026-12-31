"""야후 일봉(DataFrame) → DailyCandle 과 당일 등락률. 가격은 USD 다."""

from __future__ import annotations

from decimal import Decimal

import pandas as pd

from pipelines.stocks.models import DailyCandle

_SCALE = Decimal("0.0001")


def _price(value: float) -> Decimal:
    return Decimal(str(value)).quantize(_SCALE)


def to_us_candles(frame: pd.DataFrame, ticker: str) -> list[DailyCandle]:
    """인덱스는 거래소 현지 날짜다. 장중이면 마지막 봉의 종가 자리에 현재가가 있다.
    야후는 거래대금을 주지 않아 비워 둔다."""
    return [
        DailyCandle(
            ticker=ticker,
            trade_date=day.date(),
            open=_price(row["Open"]),
            high=_price(row["High"]),
            low=_price(row["Low"]),
            close=_price(row["Close"]),
            trade_volume=0 if pd.isna(row["Volume"]) else int(row["Volume"]),
        )
        for day, row in frame.iterrows()
    ]


def change_rate(candles: list[DailyCandle]) -> Decimal | None:
    """마지막 봉의 전 거래일 종가 대비 등락률(%). 봉이 하나뿐이면 None."""
    if len(candles) < 2 or candles[-2].close <= 0:
        return None
    return ((candles[-1].close / candles[-2].close - 1) * 100).quantize(_SCALE)


def has_split(frame: pd.DataFrame) -> bool:
    """받은 구간 안에 주식 분할·병합이 있었는가. 있으면 그 전의 저장된 주가는 옛 기준이다."""
    return "Stock Splits" in frame and bool((frame["Stock Splits"].fillna(0) != 0).any())
