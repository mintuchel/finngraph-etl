"""Yahoo Finance(yfinance) 호출. 개인 용도로만 쓰는 비공식 API 다."""

from __future__ import annotations

from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from datetime import date

import pandas as pd
import yfinance as yf
from yfinance.exceptions import YFRateLimitError

from pipelines.common.clients.http import Blocked, HttpError

DOWNLOAD_THREADS = 4
QUOTE_PERIOD = "5d"


def yahoo_symbol(ticker: str) -> str:
    """stocks.ticker → 야후 심볼. 클래스 주식의 구분자만 다르다 (BRK.B → BRK-B)."""
    return ticker.replace(".", "-").replace(" ", "-")


@contextmanager
def yahoo_errors() -> Iterator[None]:
    """종목별 호출의 오류를 감추지 않게 하고, 호출 제한은 Blocked 로 바꾼다."""
    hidden = yf.config.debug.hide_exceptions
    yf.config.debug.hide_exceptions = False
    try:
        yield
    except YFRateLimitError as exc:
        raise Blocked(f"Yahoo Finance 호출 제한: {exc}") from exc
    finally:
        yf.config.debug.hide_exceptions = hidden


def download_daily(tickers: Iterable[str], start: date | None = None) -> dict[str, pd.DataFrame]:
    """종목별 일봉. 분할만 반영한 값이고 배당은 반영하지 않는다. start 를 비우면 최근 5거래일이다.
    분할이 있던 날은 Stock Splits 열에 비율이 있다.

    yf.download 는 종목별 오류를 삼키고 빈 열을 준다. 시세가 없는 종목은 결과에서 빠지고, 전부
    비어 있으면 호출이 막힌 것으로 보고 실패시킨다.
    """
    symbols = {yahoo_symbol(t): t for t in tickers}
    if not symbols:
        return {}
    period = {"start": start.isoformat()} if start else {"period": QUOTE_PERIOD}
    data = yf.download(
        list(symbols),
        **period,
        auto_adjust=False,
        actions=True,
        group_by="ticker",
        threads=DOWNLOAD_THREADS,
        progress=False,
        timeout=30,
    )
    frames = {}
    for symbol, ticker in symbols.items():
        if data is None or symbol not in data.columns.get_level_values(0):
            continue
        frame = data[symbol].dropna(subset=["Open", "High", "Low", "Close"])
        if not frame.empty:
            frames[ticker] = frame
    if not frames:
        raise HttpError(f"Yahoo Finance 일봉이 모두 비어 있다 ({len(symbols)}종목)")
    return frames


class KrwRates:
    """통화 1단위의 최신 원화 환율. 통화마다 한 번만 받는다."""

    def __init__(self) -> None:
        self._rates: dict[str, float] = {"KRW": 1.0}

    def get(self, currency: str) -> float:
        if currency not in self._rates:
            symbol = f"{currency}KRW=X"
            frame = download_daily([symbol])[symbol]
            self._rates[currency] = float(frame["Close"].iloc[-1])
        return self._rates[currency]
