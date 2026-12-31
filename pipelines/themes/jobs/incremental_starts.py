"""task: resolve_starts — 테마 봉 정시 계산의 시작일을 DB 에서 정한다.

일봉은 theme_candles_daily 의 최신 거래일, 기간봉은 theme_candles_period 의 주봉·월봉 중 더 뒤처진
쪽의 최신 base_date 를 기준으로, 그 OVERLAP 앞부터 다시 계산한다. 종목 일봉을 더 과거부터 다시 받은
런이 깨웠으면 그 시작일의 OVERLAP 앞까지 당긴다. DAG 런의 첫 task 가 한 번만 읽어 하위 task 에
넘긴다 — 일봉 task 가 적재하면 최신 거래일이 움직여, 뒤 task 가 다시 읽으면 공백이 가려진다.
"""

from __future__ import annotations

from collections.abc import Iterable
from datetime import date, timedelta
from typing import Any

from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.stocks.transformers.candles import latest_period_start
from pipelines.themes.repositories.theme_candles_daily import select_latest_trade_date
from pipelines.themes.repositories.theme_candles_period import select_latest_base_dates

logger = get_logger(__name__)

OVERLAP = timedelta(days=10)
CHANGED_FROM = "changed_from"


def earliest_changed_from(extras: Iterable[dict[str, Any] | None]) -> date | None:
    """런을 깨운 Asset 이벤트들 중 가장 이른 changed_from. 이벤트 여러 건이 한 런으로 합쳐질 수
    있다. 당일 시세처럼 싣지 않은 이벤트뿐이면 None."""
    values = [extra[CHANGED_FROM] for extra in extras if extra and extra.get(CHANGED_FROM)]
    return min((date.fromisoformat(value) for value in values), default=None)


def incremental_starts(changed_from: date | None = None) -> dict[str, str | None]:
    """{"daily": 일봉 시작일, "period": 기간봉 시작일} 을 ISO 문자열로 돌려준다(XCom 용).

    테이블이 비어 있으면 None — job 이 기본값(종목 일봉의 첫 거래일)부터 계산한다.
    """
    with connection() as conn:
        latest_daily = select_latest_trade_date(conn)
        latest_period = latest_period_start(select_latest_base_dates(conn))
    daily = latest_daily - OVERLAP if latest_daily else None
    period = latest_period - OVERLAP if latest_period else None
    if changed_from is not None:
        changed_start = changed_from - OVERLAP
        daily = min(daily, changed_start) if daily else None
        period = min(period, changed_start) if period else None
    logger.info("테마 봉 시작일: 일봉 %s, 기간봉 %s", daily, period)
    return {
        "daily": daily.isoformat() if daily else None,
        "period": period.isoformat() if period else None,
    }


def as_date(value: str | None) -> date | None:
    return date.fromisoformat(value) if value else None


def earliest_start(starts: dict[str, str | None]) -> date | None:
    """등락률 계산의 시작일 — 일봉·기간봉 시작일 중 이른 쪽. 하나라도 None 이면 None(처음부터)."""
    daily, period = as_date(starts["daily"]), as_date(starts["period"])
    if daily is None or period is None:
        return None
    return min(daily, period)
