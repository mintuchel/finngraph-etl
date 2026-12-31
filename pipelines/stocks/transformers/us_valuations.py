"""네이버 해외주식 연도별 투자지표 → Valuation. 주당 금액은 네이버가 환산한 원화를 쓴다."""

from __future__ import annotations

import re
from datetime import datetime
from decimal import Decimal

from pipelines.common.fiscal import fiscal_year_of
from pipelines.stocks.models import Valuation
from pipelines.stocks.transformers.indicators import _roe, _scaled
from pipelines.stocks.transformers.us import _number

_CURRENCY = re.compile(r"^([A-Z]{3})\(")
_YEAR_KEY = re.compile(r"^\d{4}\.\d{2}\.\d{2}$")
_OVERFLOW_GUARD = Decimal("10000000")


def financial_currency(ratios: dict) -> str | None:
    """재무제표 통화. unit 이 "TWD(백만). %, 배 생략" 꼴로 온다."""
    match = _CURRENCY.match(ratios.get("unit") or "")
    return match.group(1) if match else None


def to_us_valuations(ratios: dict, ticker: str) -> list[Valuation]:
    """회계연도별 한 행. EPS 와 BPS 가 모두 없는 연도(상장 전 등)는 버린다.

    ROE 는 국내와 같이 EPS/BPS 로 계산한다. 무배당이면 배당수익률이 비어 온다. 적자인데
    PER 이 오는 종목이 있어 적자 연도의 PER 은 버린다.
    """
    rows = {row["title"]: row["columns"] for row in ratios.get("rowList") or []}

    def amount(title: str, key: str) -> Decimal | None:
        return _scaled(_number((rows.get(title, {}).get(key) or {}).get("krw")))

    def ratio(title: str, key: str) -> Decimal | None:
        number = amount(title, key)
        return number if number is not None and abs(number) < _OVERFLOW_GUARD else None

    valuations: dict[int, Valuation] = {}
    keys = [t["key"] for t in ratios.get("trTitleList") or [] if t.get("isConsensus") != "Y"]
    for key in sorted(k for k in keys if _YEAR_KEY.match(k)):
        eps, bps = amount("EPS", key), amount("BPS", key)
        if eps is None and bps is None:
            continue
        year = fiscal_year_of(datetime.strptime(key, "%Y.%m.%d").date())
        valuations[year] = Valuation(
            ticker=ticker,
            fiscal_year=year,
            per=ratio("PER", key) if eps and eps > 0 else None,
            pbr=ratio("PBR", key),
            roe=_roe(eps, bps),
            eps=eps,
            bps=bps,
            div=ratio("배당수익률", key),
            dps=amount("DPS", key),
            payout_ratio=ratio("배당성향", key),
        )
    return list(valuations.values())
