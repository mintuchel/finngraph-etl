"""테마 지수 계산 — 순수 함수.

DB를 모른다. 구성 종목 일봉 행을 받아 시총 가중(종목당 상한) 체인 링크 지수를 돌려준다.
로더가 조회·적재를 맡고, 여기서는 규칙만 다룬다.

시총 가중에 상한을 두는 이유는 대형주 한 종목이 테마 지수를 그 종목 차트로 만들어 버리기
때문이다. 상한을 넘는 비중은 나머지 종목에 원시 시총 비율로 다시 나눈다.
"""

from __future__ import annotations

from datetime import date
from decimal import ROUND_HALF_UP, Decimal

from pipelines.themes.models import ConstituentCandle, ThemeCandle

BASE_INDEX = Decimal("1000")
DEFAULT_CAP = Decimal("0.25")
MAX_DAILY_RETURN = Decimal("0.30")
_QUANT = Decimal("0.0001")


def resolve_start(start: date | None, first_trade_date: date | None) -> date:
    """백필 시작일. 인자가 없으면 종목 일봉의 첫 거래일, 그것도 없으면 계산할 수 없다."""
    if start is not None:
        return start
    if first_trade_date is None:
        raise ValueError("종목 일봉이 없어 테마 봉 시작일을 정할 수 없다")
    return first_trade_date


def cap_weights(mcaps: dict[int, Decimal], cap: Decimal = DEFAULT_CAP) -> dict[int, Decimal]:
    """시총 비례 가중치에 종목당 상한을 적용한다.

    mcaps는 stock_id → 시가총액(모두 0 보다 커야 한다). 결과의 합은 1이다. n × cap ≤ 1
    (종목 4개 이하)이면 상한을 지키는 유일한 해는 동일 가중 1/n이라 cap을 넘을 수 있다.
    """
    if not mcaps:
        return {}

    n = len(mcaps)
    if n * cap <= 1:
        equal = Decimal(1) / Decimal(n)
        return {stock_id: equal for stock_id in mcaps}

    fixed: set[int] = set()
    while True:
        remaining = Decimal(1) - cap * len(fixed)
        free_total = sum(m for stock_id, m in mcaps.items() if stock_id not in fixed)
        weights = {
            stock_id: cap if stock_id in fixed else m / free_total * remaining
            for stock_id, m in mcaps.items()
        }
        over = [s for s, w in weights.items() if s not in fixed and w > cap]
        if not over:
            return weights
        fixed.update(over)


_FIELDS = ("open", "high", "low", "close")


def _q(value: Decimal) -> Decimal:
    return value.quantize(_QUANT, rounding=ROUND_HALF_UP)


def _blend(
    level: Decimal,
    weights: dict[int, Decimal],
    parts: list[tuple[ConstituentCandle, ConstituentCandle]],
    field: str,
) -> Decimal:
    """직전 지수 × Σ 가중치 × (오늘 field / 어제 종가)."""
    return level * sum(weights[t.stock_id] * getattr(t, field) / y.close for t, y in parts)


def _sum_trade_value(candles) -> int | None:
    values = [c.trade_value for c in candles if c.trade_value is not None]
    return sum(values) if values else None


def compute_theme_candles(
    theme_id: int,
    rows: list[ConstituentCandle],
    calendar: list[date],
    start: date,
    end: date,
    anchor_close: Decimal | None,
    cap: Decimal = DEFAULT_CAP,
) -> list[ThemeCandle]:
    """구간 [start, end]의 테마 지수 일봉을 체인 링크로 계산한다.

    거래일 t의 지수는 직전 지수 종가 P에 구성 종목의 t-1 → t 수익률을 가중 합해 만든다.
    t-1은 시장 캘린더(calendar) 기준이다. t-1이나 t 봉이 없는 종목, listed_shares가
    없는 종목은 그날만 빠지고 나머지로 비중을 다시 나눈다. 하루 수익률 절댓값이
    MAX_DAILY_RETURN을 넘는 종목도 그날만 빠진다. 참여 종목이 0이면 행을 만들지 않고
    P를 그대로 다음 날로 넘긴다. 거래량·거래대금은 참여 종목의 합이고, 거래대금은 값이 있는
    종목만 더하며 하나도 없으면 None 이다.

    rows는 start 직전 거래일부터 end 까지의 구성 종목 일봉. calendar는 오름차순 시장 거래일로
    start 직전 거래일을 포함해야 첫날이 계산된다. anchor_close는 start 이전 마지막 테마 종가로,
    없으면 첫 계산 가능일을 BASE_INDEX에서 시작한다. 지수값은 소수 4 자리로 반올림된다.
    """
    by_date: dict[date, dict[int, ConstituentCandle]] = {}
    for row in rows:
        by_date.setdefault(row.trade_date, {})[row.stock_id] = row

    level: Decimal | None = anchor_close
    out: list[ThemeCandle] = []

    for idx, day in enumerate(calendar):
        if day < start or day > end or idx == 0:
            continue
        today = by_date.get(day, {})
        yesterday = by_date.get(calendar[idx - 1], {})

        parts = [
            (today[s], yesterday[s])
            for s in today
            if s in yesterday
            and yesterday[s].close > 0
            and abs(today[s].close / yesterday[s].close - 1) <= MAX_DAILY_RETURN
            and today[s].listed_shares is not None
            and today[s].listed_shares > 0
        ]
        if not parts:
            continue

        if level is None:
            level = BASE_INDEX

        weights = cap_weights({t.stock_id: y.close * t.listed_shares for t, y in parts}, cap)
        op, hi, lo, cl = (_blend(level, weights, parts, field) for field in _FIELDS)
        hi = max(op, hi, lo, cl)
        lo = min(op, hi, lo, cl)

        out.append(
            ThemeCandle(
                theme_id=theme_id,
                trade_date=day,
                open=_q(op),
                high=_q(hi),
                low=_q(lo),
                close=_q(cl),
                trade_volume=sum(t.trade_volume for t, _ in parts),
                trade_value=_sum_trade_value(t for t, _ in parts),
            )
        )
        level = cl

    return out
