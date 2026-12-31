from __future__ import annotations

from decimal import Decimal

from pipelines.stocks.models import Valuation

_SCALE = Decimal("0.0001")
_FIELDS = ("BPS", "PER", "PBR", "EPS", "DIV", "DPS")
_OVERFLOW_GUARD = Decimal("10000000")


def _dec(value) -> Decimal:
    return Decimal(str(value)).quantize(_SCALE)


def _ratio_or_none(numerator: Decimal, denominator: Decimal) -> Decimal | None:
    ratio = (numerator / denominator * 100).quantize(_SCALE)
    return ratio if abs(ratio) < _OVERFLOW_GUARD else None


def _positive_or_none(value) -> Decimal | None:
    number = _dec(value)
    return number if number > 0 else None


def to_valuations(records: list[dict], fiscal_year: int) -> list[Valuation]:
    """KRX 값을 그대로 쓰고 ROE = EPS/BPS×100, 배당성향 = DPS/EPS×100 을 계산한다.

    KRX는 계산 불가 값을 0으로 준다(적자 → EPS·PER 0). 그래서 EPS·BPS·PER·PBR의 0은 NULL로,
    DIV·DPS의 0은 무배당이라 0으로 둔다. 전 종목 전 컬럼이 0이면 휴장일 응답이라 버린다.
    """
    if all(float(r[f] or 0) == 0 for r in records for f in _FIELDS):
        return []

    valuations = []
    for r in records:
        eps = _positive_or_none(r["EPS"])
        bps = _positive_or_none(r["BPS"])
        dps = _dec(r["DPS"])
        valuations.append(
            Valuation(
                ticker=str(r["ticker"]),
                fiscal_year=fiscal_year,
                per=_positive_or_none(r["PER"]),
                pbr=_positive_or_none(r["PBR"]),
                roe=_ratio_or_none(eps, bps) if eps and bps else None,
                eps=eps,
                bps=bps,
                div=_dec(r["DIV"]),
                dps=dps,
                payout_ratio=_ratio_or_none(dps, eps) if eps else None,
            )
        )
    return valuations
