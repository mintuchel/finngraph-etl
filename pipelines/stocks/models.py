from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal

DOMESTIC_EXCHANGES = ("KOSPI", "KOSDAQ")
US_EXCHANGES = ("NASDAQ", "NYSE", "AMEX")


@dataclass(frozen=True)
class MasterStock:
    ticker: str
    isin: str
    name: str
    exchange: str
    is_krx100: bool = False
    is_krx300: bool = False
    is_kosdaq150: bool = False

    @property
    def is_collect_target(self) -> bool:
        """수집 대상 여부. KRX300·KOSDAQ150 편입 종목만 stocks 에 새로 넣고 데이터를 모은다.

        DB 쪽 조건은 repositories/stocks.py 의 COLLECT_TARGET_WHERE 와 같아야 한다.
        """
        return self.is_krx300 or self.is_kosdaq150


@dataclass(frozen=True)
class DailyCandle:
    ticker: str
    trade_date: date
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    trade_volume: int
    trade_value: int | None = None


@dataclass(frozen=True)
class InvestorFlow:
    ticker: str
    trade_date: date
    individual_net_qty: int
    institution_net_qty: int
    foreign_net_qty: int
    foreign_hold_ratio: Decimal | None


@dataclass(frozen=True)
class Valuation:
    ticker: str
    fiscal_year: int
    per: Decimal | None
    pbr: Decimal | None
    roe: Decimal | None
    eps: Decimal | None
    bps: Decimal | None
    div: Decimal | None
    dps: Decimal | None
    payout_ratio: Decimal | None


@dataclass(frozen=True)
class StockQuote:
    """폴링 시세에서 오는 stocks 의 당일 값. 일봉(DailyCandle)과 같은 응답에서 나온다."""

    ticker: str
    change_rate: Decimal | None
    market_cap: int | None


@dataclass(frozen=True)
class StockIndicators:
    """종목 상세에서만 오는 투자지표. 등락률·시총은 폴링 시세(StockQuote)가 쓴다."""

    ticker: str
    per: Decimal | None
    eps: Decimal | None
    pbr: Decimal | None
    bps: Decimal | None
    roe: Decimal | None
    week52_high: Decimal | None
    week52_low: Decimal | None
    dps: Decimal | None
    div: Decimal | None
    listed_shares: int | None


@dataclass(frozen=True)
class UsStock:
    """네이버 해외주식 목록(시총 상위·인기 종목)에서 온 미국 종목. reuters_code 는 네이버 종목별
    API 의 키라 DB 에는 넣지 않고 잡 안에서만 쓴다. isin 은 목록에 없어 마스터 동기화만 채운다."""

    ticker: str
    name: str
    exchange: str
    reuters_code: str
    isin: str | None = None


@dataclass(frozen=True)
class UsStockSnapshot:
    """네이버 해외주식 basic 에서 오는 stocks 의 최신 값. 시총은 네이버가 환산한 원화
    (marketValueKrwRaw)다. EPS·BPS·DPS 는 snapshot_in_krw 가 원화로 바꾸고, 52주 최고·최저는
    일봉과 같은 USD 로 둔다."""

    ticker: str
    exchange: str
    market_cap: int | None
    change_rate: Decimal | None
    per: Decimal | None
    eps: Decimal | None
    pbr: Decimal | None
    bps: Decimal | None
    roe: Decimal | None
    week52_high: Decimal | None
    week52_low: Decimal | None
    dps: Decimal | None
    div: Decimal | None
    listed_shares: int | None
