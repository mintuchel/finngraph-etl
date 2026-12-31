"""미국 일봉 수집 — 야후에서 여러 종목을 한 번에 받아 배치마다 커밋한다. 가격은 USD 다."""

from __future__ import annotations

from datetime import date, timedelta

from pipelines.common.chunks import chunked
from pipelines.common.clients.http import Blocked
from pipelines.common.clients.postgres import connection
from pipelines.common.clients.yahoo import download_daily
from pipelines.common.failures import (
    NonRetryableError,
    UpstreamDataMissing,
    check_failure_rate,
)
from pipelines.common.logging import get_logger
from pipelines.stocks.jobs.backfill_daily_candles import is_filled, today
from pipelines.stocks.repositories.stock_candles_daily import (
    select_earliest_trade_dates,
    upsert_daily_candles,
)
from pipelines.stocks.repositories.stocks import select_us_stock_ids, update_change_rates
from pipelines.stocks.transformers.candles import default_start
from pipelines.stocks.transformers.us_candles import change_rate, has_split, to_us_candles

logger = get_logger(__name__)

RECENT_DAYS = 10


def resolve_us_start(start_date: date | None = None) -> date:
    """최근 일봉을 다시 받을 시작일. 비우면 RECENT_DAYS 전이다."""
    run_date = today()
    if start_date is None:
        return run_date - timedelta(days=RECENT_DAYS)
    if start_date >= run_date:
        raise ValueError(f"시작일({start_date})은 어제까지여야 한다.")
    return start_date


def _us_stock_ids() -> dict[str, int]:
    with connection() as conn:
        stock_ids = {ticker: i for (_, ticker), i in select_us_stock_ids(conn).items()}
    if not stock_ids:
        raise UpstreamDataMissing("미국 종목이 없다 — stocks_us_master_sync 를 먼저 실행")
    return stock_ids


def _collect(stock_ids: dict[str, int], start: date | None) -> tuple[int, int, list[str]]:
    """(적재한 행 수, 실패한 종목 수, 구간 안에 주식 분할이 있던 종목)"""
    loaded, failed, split = 0, 0, []
    for batch in chunked(sorted(stock_ids)):
        try:
            frames = download_daily(batch, start)
        except (Blocked, NonRetryableError):
            raise
        except Exception as exc:
            failed += len(batch)
            logger.warning("미국 일봉 배치 호출 실패 %s~%s: %r", batch[0], batch[-1], exc)
            continue

        candles, rates = [], {}
        for ticker in batch:
            if ticker not in frames:
                failed += 1
                logger.warning("미국 일봉 없음 %s", ticker)
                continue
            rows = to_us_candles(frames[ticker], ticker)
            candles.extend(rows if start else rows[-1:])
            rate = change_rate(rows)
            if rate is not None:
                rates[stock_ids[ticker]] = rate
            if has_split(frames[ticker]):
                split.append(ticker)
        with connection() as conn:
            upsert_daily_candles(conn, stock_ids, candles)
            update_change_rates(conn, rates)
        loaded += len(candles)

    logger.info("미국 일봉: 종목 %d, 행 %d, 실패 %d", len(stock_ids), loaded, failed)
    return loaded, failed, split


def collect_us_quotes() -> int:
    """당일 일봉과 등락률을 갱신한다. 장중에는 종가 자리에 현재가가 들어가고, 다음 실행이
    덮어쓴다."""
    stock_ids = _us_stock_ids()
    loaded, failed, _ = _collect(stock_ids, None)
    check_failure_rate(failed, len(stock_ids))
    return loaded


def refresh_us_daily_candles(start: date) -> list[str]:
    """전 종목의 start 부터의 일봉을 다시 받아 덮어쓴다.

    그 구간에 주식 분할이 있던 종목은 과거 주가의 기준이 통째로 바뀌므로 2년치를 다시 받고,
    기간봉도 처음부터 다시 계산하도록 그 종목들을 돌려준다.
    """
    stock_ids = _us_stock_ids()
    _, failed, split = _collect(stock_ids, start)
    if split:
        logger.info("주식 분할 — 과거 일봉을 다시 받는다: %s", split)
        targets = {ticker: stock_ids[ticker] for ticker in split}
        _, split_failed, _ = _collect(targets, default_start(today()))
        check_failure_rate(split_failed, len(split))
    check_failure_rate(failed, len(stock_ids))
    return split


def backfill_us_daily_candles(refetch_tickers: list[str] | None = None) -> int:
    """일봉이 2년 전까지 닿지 않는 종목의 2년치를 받는다. refetch_tickers 를 주면 그 종목만
    다시 받아 덮어쓴다.

    상장한 지 2년이 안 된 종목은 매번 대상이 되지만, 여러 종목을 한 번에 받아 부담이 없다.
    """
    stock_ids = _us_stock_ids()
    start = default_start(today())
    if refetch_tickers:
        unknown = sorted(set(refetch_tickers) - set(stock_ids))
        if unknown:
            raise ValueError(f"stocks 에 없는 미국 종목: {unknown}")
        targets = {ticker: stock_ids[ticker] for ticker in refetch_tickers}
    else:
        with connection() as conn:
            earliest = select_earliest_trade_dates(conn, list(stock_ids.values()))
        targets = {t: i for t, i in stock_ids.items() if not is_filled(earliest.get(i), start)}
    if not targets:
        logger.info("과거 일봉을 채울 미국 종목이 없다")
        return 0

    loaded, failed, _ = _collect(targets, start)
    check_failure_rate(failed, len(targets) if refetch_tickers else len(stock_ids))
    return loaded
