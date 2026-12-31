from __future__ import annotations

import csv
import re
from collections.abc import Iterable
from dataclasses import replace
from decimal import Decimal, InvalidOperation
from pathlib import Path

from pydantic import BaseModel

from pipelines.stocks.models import US_EXCHANGES, UsStock, UsStockSnapshot
from pipelines.stocks.transformers.indicators import _roe, _scaled

EXCHANGES = {
    "NSQ": "NASDAQ",
    "NYS": "NYSE",
    "AMS": "AMEX",
    "NASDAQ": "NASDAQ",
    "NYSE": "NYSE",
    "AMEX": "AMEX",
}

PINNED_US_STOCKS_CSV = Path(__file__).resolve().parents[1] / "data" / "us_pinned_stocks.csv"
PINNED_CSV_COLUMNS = ("reuters_code", "ticker", "name", "exchange")
_US_TICKER = re.compile(r"^[A-Z][A-Z0-9]{0,4}([ .][A-Z])?$")
_REUTERS_CODE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._]*$")

_NON_NUMERIC = re.compile(r"[^0-9.\-]")


class _MarketRow(BaseModel):
    """시가총액 상위 목록 한 행."""

    reutersCode: str
    symbolCode: str
    stockName: str
    stockExchangeType: dict


class _PopularPrice(BaseModel):
    itemCode: str
    symbolCode: str
    itemName: str
    exchangeCode: str


class _TotalInfo(BaseModel):
    code: str
    value: str | None = None


class _Basic(BaseModel):
    marketValueKrwRaw: int | None = None
    fluctuationsRatioRaw: Decimal | None = None
    countOfListedStock: int | None = None
    stockItemTotalInfos: list[_TotalInfo] = []


def _number(text: str | None) -> Decimal | None:
    if text is None:
        return None
    cleaned = _NON_NUMERIC.sub("", text)
    if cleaned in ("", "-", "."):
        return None
    try:
        return Decimal(cleaned)
    except InvalidOperation:
        return None


def _exchange(code: str) -> str:
    try:
        return EXCHANGES[code]
    except KeyError:
        raise ValueError(f"모르는 거래소 코드: {code}") from None


class InvalidPinnedUsStocksCsv(ValueError):
    """us_pinned_stocks.csv 의 형식 오류. 메시지에 줄 번호를 넣는다."""


def load_pinned_us_stocks(path: Path = PINNED_US_STOCKS_CSV) -> list[UsStock]:
    """목록 API 에 안 나와도 항상 수집할 미국 종목. 빈 줄은 건너뛴다."""
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if tuple(reader.fieldnames or ()) != PINNED_CSV_COLUMNS:
            raise InvalidPinnedUsStocksCsv(
                f"{path.name}: 헤더는 {','.join(PINNED_CSV_COLUMNS)} 이어야 한다"
            )
        stocks: list[UsStock] = []
        seen: dict[str, int] = {}
        for row in reader:
            line = reader.line_num
            if not any((v or "").strip() for v in row.values()):
                continue
            reuters_code, ticker, name, exchange = (
                (row[c] or "").strip() for c in PINNED_CSV_COLUMNS
            )
            if not _REUTERS_CODE.match(reuters_code):
                raise InvalidPinnedUsStocksCsv(
                    f"{path.name}:{line}: reuters_code 형식이 아니다: {reuters_code!r}"
                )
            if not _US_TICKER.match(ticker):
                raise InvalidPinnedUsStocksCsv(
                    f"{path.name}:{line}: ticker 는 대문자 영문 심볼: {ticker!r}"
                )
            if not name:
                raise InvalidPinnedUsStocksCsv(f"{path.name}:{line}: name 이 비어 있다")
            if exchange not in US_EXCHANGES:
                raise InvalidPinnedUsStocksCsv(
                    f"{path.name}:{line}: exchange 는 {sorted(US_EXCHANGES)} 중 하나: {exchange!r}"
                )
            if reuters_code in seen:
                raise InvalidPinnedUsStocksCsv(
                    f"{path.name}:{line}: reuters_code {reuters_code!r} 가 "
                    f"{seen[reuters_code]}행과 겹친다"
                )
            seen[reuters_code] = line
            stocks.append(UsStock(ticker, name, exchange, reuters_code))
    return stocks


def to_us_stocks(
    market_rows: list[dict],
    popular_items: list[dict],
    pinned: Iterable[UsStock] = (),
) -> list[UsStock]:
    """시총 상위·인기 종목·고정 종목(CSV)을 이 순서로 합친다. 같은 종목(reutersCode)은 먼저 온
    쪽을 남기므로, 고정 종목이 목록 API 에도 나오면 API 값(이름 등)을 쓴다."""
    stocks: dict[str, UsStock] = {}
    for row in market_rows:
        r = _MarketRow.model_validate(row)
        stocks.setdefault(
            r.reutersCode,
            UsStock(
                ticker=r.symbolCode,
                name=r.stockName.strip(),
                exchange=_exchange(r.stockExchangeType["code"]),
                reuters_code=r.reutersCode,
            ),
        )
    for item in popular_items:
        p = _PopularPrice.model_validate(item["price"])
        stocks.setdefault(
            p.itemCode,
            UsStock(
                ticker=p.symbolCode,
                name=p.itemName.strip(),
                exchange=_exchange(p.exchangeCode),
                reuters_code=p.itemCode,
            ),
        )
    for s in pinned:
        stocks.setdefault(s.reuters_code, s)
    return list(stocks.values())


def to_us_snapshot(basic: dict, exchange: str, ticker: str) -> UsStockSnapshot:
    """basic 응답의 stocks 최신 값. 시총은 네이버 원화 환산값, 적자 PER·무배당은 NULL."""
    b = _Basic.model_validate(basic)
    info = {i.code: _number(i.value) for i in b.stockItemTotalInfos}
    eps, bps = _scaled(info.get("eps")), _scaled(info.get("bps"))
    return UsStockSnapshot(
        ticker=ticker,
        exchange=exchange,
        market_cap=b.marketValueKrwRaw,
        change_rate=_scaled(b.fluctuationsRatioRaw),
        per=_scaled(info.get("per")),
        eps=eps,
        pbr=_scaled(info.get("pbr")),
        bps=bps,
        roe=_roe(eps, bps),
        week52_high=_scaled(info.get("highPriceOf52Weeks")),
        week52_low=_scaled(info.get("lowPriceOf52Weeks")),
        dps=_scaled(info.get("dividend")),
        div=_scaled(info.get("dividendYieldRatio")),
        listed_shares=b.countOfListedStock,
    )


def _in_krw(amount: Decimal | None, rate: float | None) -> Decimal | None:
    return _scaled(amount * Decimal(str(rate))) if amount is not None and rate else None


def snapshot_in_krw(
    snapshot: UsStockSnapshot, financial_rate: float | None, usd_rate: float
) -> UsStockSnapshot:
    """주당 금액을 원화로 바꾼다. EPS·BPS 는 재무제표 통화(TSMC 는 TWD), DPS 는 USD 로 온다.
    재무제표 통화를 모르면 EPS·BPS 는 NULL 이다."""
    return replace(
        snapshot,
        eps=_in_krw(snapshot.eps, financial_rate),
        bps=_in_krw(snapshot.bps, financial_rate),
        dps=_in_krw(snapshot.dps, usd_rate),
    )
