from __future__ import annotations

from dataclasses import dataclass

_IMAGE_URL = "https://static.toss.im/png-icons/securities/icn-sec-fill-{ticker}.png"


def stock_image_url(ticker: str) -> str:
    """토스 종목 아이콘 주소. 국내는 6자리 종목코드, 미국은 심볼을 쓴다."""
    return _IMAGE_URL.format(ticker=ticker)


@dataclass(frozen=True)
class DartCorp:
    corp_code: str
    name: str
    stock_code: str | None

    @property
    def image_url(self) -> str | None:
        return stock_image_url(self.stock_code) if self.stock_code else None


@dataclass(frozen=True)
class CompanyTarget:
    """수집 대상 회사와 그 회사의 보통주 ticker."""

    company_id: int
    ticker: str
    corp_code: str


@dataclass(frozen=True)
class IncomeStatement:
    company_id: int
    fiscal_year: int
    is_consensus: bool
    sales: int | None
    operating_profit: int | None
    operating_profit_margin: float | None
    net_profit_margin: float | None


@dataclass(frozen=True)
class BalanceSheet:
    corp_code: str
    fiscal_year: int
    total_assets: int | None
    total_equity: int | None
    total_liabilities: int | None


@dataclass(frozen=True)
class UsCompany:
    """네이버 해외주식 overview 에서 온 미국 회사. stocks(exchange, ticker)로 잇는다."""

    ticker: str
    exchange: str
    name: str
    description: str | None
    image_url: str
