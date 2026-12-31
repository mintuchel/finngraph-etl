from __future__ import annotations

from datetime import date, datetime, timedelta

from pipelines.common.clients.http import Blocked, HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.stocks.extractors.naver import fetch_sise
from pipelines.stocks.repositories.stock_candles_daily import (
    select_earliest_trade_dates,
    upsert_daily_candles,
)
from pipelines.stocks.repositories.stocks import select_stock_ids
from pipelines.stocks.transformers.candles import default_start, parse_sise

logger = get_logger(__name__)

PROGRESS_EVERY = 10
SKIP_TOLERANCE = timedelta(days=7)
RECENT_DAYS = 30


def today() -> date:
    """서울 날짜. 장 시작 전(08:30 KST)에 도는데 컨테이너는 UTC 라 date.today() 는 하루 전이다."""
    return datetime.now(SEOUL_TIMEZONE).date()


def resolve_start(start_date: date | None = None) -> date:
    """최근 일봉을 다시 받을 시작일. 비우면 RECENT_DAYS 전이다."""
    run_date = today()
    if start_date is None:
        return run_date - timedelta(days=RECENT_DAYS)
    if start_date >= run_date:
        raise ValueError(f"시작일({start_date})은 어제까지여야 한다. 오늘 봉은 당일 시세가 넣는다.")
    return start_date


def is_filled(earliest: date | None, start: date) -> bool:
    """가장 오래된 일봉이 구간 시작까지 닿아 있는가. 일봉이 없으면 False."""
    return earliest is not None and earliest - start <= SKIP_TOLERANCE


def backfill_daily_candles(
    tickers: list[str] | None = None,
    start: date | None = None,
) -> int:
    """종목을 하나씩 순서대로 받아, 받는 즉시 그 종목 일봉을 커밋한다.

    차단(Blocked)되면 그 자리에서 멈춘다. 그 전 종목들은 이미 커밋돼 있다.

    start 를 주면 가진 일봉과 무관하게 그날부터 어제까지 다시 받아 덮어쓴다. 비우면 2년 전부터,
    종목마다 이미 가진 일봉보다 과거만 받고(끝을 그 종목의 가장 오래된 일봉 전날로 줄인다) 이미
    채운 종목(is_filled)은 건너뛴다. 오늘 봉은 어느 쪽이든 받지 않는다 — 당일 시세 수집이 넣는다.
    """
    only_older = start is None
    start = start or default_start(today())
    end = today() - timedelta(days=1)

    with connection() as conn:
        stock_ids = select_stock_ids(conn, tickers)
        earliest = select_earliest_trade_dates(conn, list(stock_ids.values())) if only_older else {}
    logger.info(
        "일봉 수집 시작 %s~%s: 대상 %d",
        start,
        end,
        len(stock_ids),
    )

    loaded, failed, empty, skipped = 0, 0, 0, 0
    with HttpClient() as client:
        for i, ticker in enumerate(sorted(stock_ids), 1):
            held_from = earliest.get(stock_ids[ticker])
            if is_filled(held_from, start):
                skipped += 1
                continue
            ticker_end = held_from - timedelta(days=1) if held_from else end
            try:
                candles = parse_sise(fetch_sise(client, ticker, start, ticker_end), ticker)
            except (Blocked, NonRetryableError):
                raise
            except Exception as exc:
                failed += 1
                logger.warning("일봉 수집 실패 %s: %r", ticker, exc)
                continue

            if candles:
                with connection() as conn:
                    upsert_daily_candles(conn, stock_ids, candles)
                loaded += len(candles)
            else:
                empty += 1
                logger.info("일봉 없음 %s (구간 %s~%s)", ticker, start, ticker_end)
            if i % PROGRESS_EVERY == 0 or i == len(stock_ids):
                logger.info(
                    "진행 %d/%d: 행 %d, 일봉 없음 %d, 실패 %d",
                    i,
                    len(stock_ids),
                    loaded,
                    empty,
                    failed,
                )

    logger.info(
        "일봉 %s~%s: 종목 %d, 행 %d, 일봉 없음 %d, 실패 %d, 건너뜀 %d",
        start,
        end,
        len(stock_ids),
        loaded,
        empty,
        failed,
        skipped,
    )
    check_failure_rate(failed, len(stock_ids))
    return loaded
