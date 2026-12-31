"""테마 지수 일봉 계산.

구간의 첫 거래일은 t-1로만 쓰고 둘째 거래일부터 계산한다. 체인 지수라 앵커(구간 직전 테마
종가)에서 이어 붙인다. 같은 구간을 다시 돌려도 앵커가 같으면 값이 같다. 테마 하나가 실패해도
나머지는 계속 계산하고 끝에서 실패율로 판정한다.
"""

from __future__ import annotations

from datetime import date

from pipelines.common.clients.postgres import connection
from pipelines.common.failures import check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.stocks.repositories.stock_candles_daily import (
    select_first_trade_date,
    select_trading_days,
)
from pipelines.themes.repositories.theme_candles_daily import (
    select_anchors,
    select_constituent_candles,
    upsert_theme_daily_candles,
)
from pipelines.themes.repositories.theme_stocks import count_constituents, select_theme_ids
from pipelines.themes.transformers.candles import compute_theme_candles, resolve_start

logger = get_logger(__name__)


def compute_daily_candles(
    start: date | None = None, end: date | None = None, theme_ids: list[int] | None = None
) -> int:
    """구간 [start, end]의 테마 지수 일봉을 계산해 적재한다. start는 t-1로만 쓰인다.

    start를 생략하면 종목 일봉의 첫 거래일, end를 생략하면 오늘, theme_ids를 생략하면 편입
    종목이 있는 전체 테마. 적재한 행 수를 돌려준다.
    """
    end = end or date.today()
    with connection() as conn:
        start = resolve_start(start, select_first_trade_date(conn))
        targets = select_theme_ids(conn, theme_ids)
        calendar = select_trading_days(conn, start, end)
        if len(calendar) < 2:
            logger.info("테마 일봉: 구간 %s~%s에 계산할 거래일이 없다", start, end)
            return 0
        anchors = select_anchors(conn, targets, before=calendar[1])
        constituents, with_shares = count_constituents(conn, theme_ids)

    logger.info(
        "테마 일봉 계산 시작: 대상 %d테마, 구간 %s~%s, 구성 종목 %d개 중 상장주식수 있음 %d개",
        len(targets),
        start,
        end,
        constituents,
        with_shares,
    )
    if constituents and with_shares == 0:
        logger.warning(
            "구성 종목 전부 stocks.listed_shares가 비어 있다. stocks_kr_indicators_collect를 먼저 "
            "돌려야 테마 일봉이 계산된다"
        )

    total = failed = 0
    for theme_id in targets:
        try:
            with connection() as conn:
                rows = select_constituent_candles(conn, theme_id, calendar[0], end)
                candles = compute_theme_candles(
                    theme_id, rows, calendar, start, end, anchors.get(theme_id)
                )
                upsert_theme_daily_candles(conn, candles)
        except Exception as exc:
            failed += 1
            logger.warning("테마 일봉 계산 실패 theme_id=%s: %r", theme_id, exc)
            continue
        total += len(candles)

    logger.info("테마 일봉 계산 완료: %d행, 실패 %d테마", total, failed)
    check_failure_rate(failed, len(targets))
    return total
