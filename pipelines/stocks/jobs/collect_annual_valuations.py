from __future__ import annotations

from datetime import date

from pipelines.common.clients.http import HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import FailureRateExceeded, NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.stocks.extractors.krx import fetch_fundamentals
from pipelines.stocks.extractors.naver import fetch_sise
from pipelines.stocks.repositories.stock_valuations import (
    select_latest_fiscal_year,
    select_tickers_without_valuations,
    upsert_valuations,
)
from pipelines.stocks.repositories.stocks import select_collect_target_ids
from pipelines.stocks.transformers.candles import parse_trading_days
from pipelines.stocks.transformers.valuations import to_valuations

logger = get_logger(__name__)

DEFAULT_START_YEAR = 2015

MAX_CONSECUTIVE_FAILURES = 5


def _trading_days(start: date, end: date) -> list[date]:
    with HttpClient() as client:
        return parse_trading_days(fetch_sise(client, "KOSPI", start, end))


def _year_end_days(days: list[date]) -> dict[int, date]:
    year_ends: dict[int, date] = {}
    for day in days:
        year_ends[day.year] = max(year_ends.get(day.year, day), day)
    return year_ends


def incremental_start_year(today: date | None = None) -> int:
    """정시 DAG 의 시작 연도 — 적재된 가장 최신 연도의 다음 해부터, 늦어도 작년부터.

    작년은 이미 있어도 다시 받는다(upsert). 테이블이 비어 있으면 DEFAULT_START_YEAR 다.
    """
    last_year = (today or date.today()).year - 1
    with connection() as conn:
        latest = select_latest_fiscal_year(conn)
    if latest is None:
        return DEFAULT_START_YEAR
    return min(latest + 1, last_year)


def tickers_without_valuations(today: date | None = None) -> list[str]:
    """백필 대상 — 투자지표가 한 해도 없는 수집 대상 종목. 올해 상장한 종목은 뺀다."""
    with connection() as conn:
        return select_tickers_without_valuations(
            conn, (today or date.today()).replace(month=1, day=1)
        )


def collect_annual_valuations(
    tickers: list[str] | None = None,
    start_year: int = DEFAULT_START_YEAR,
    end_year: int | None = None,
) -> int:
    """연도별 투자지표. 각 연도 마지막 거래일의 KRX 전종목 스냅샷을 그 해 값으로 적재한다.

    end_year 기본값은 작년이다. 진행 중인 연도는 연말 스냅샷이 없어 받지 않는다
    (최신 값은 collect_indicators가 stocks에 채운다).
    """
    this_year = date.today().year
    end_year = end_year or this_year - 1
    if end_year >= this_year:
        raise ValueError(f"진행 중인 연도({end_year})는 연말 스냅샷이 없다. end_year는 작년까지다.")
    if start_year > end_year:
        raise ValueError(f"start_year({start_year})가 end_year({end_year})보다 크다.")

    year_ends = _year_end_days(_trading_days(date(start_year, 1, 1), date(end_year, 12, 31)))
    missing = [y for y in range(start_year, end_year + 1) if y not in year_ends]
    if missing:
        raise RuntimeError(
            f"거래일 달력에 비어 있는 연도가 있다 {missing}. "
            "네이버가 막았거나 응답 포맷이 바뀌었을 수 있다."
        )

    with connection() as conn:
        stock_ids = select_collect_target_ids(conn, tickers)

    years = sorted(year_ends)
    preflight_raw = fetch_fundamentals(year_ends[years[-1]])

    loaded, failed, consecutive_failures = 0, 0, 0
    for year in years:
        day = year_ends[year]
        try:
            raw = preflight_raw if year == years[-1] else fetch_fundamentals(day)
            valuations = to_valuations(raw, year)
        except NonRetryableError:
            raise
        except Exception as exc:
            failed += 1
            consecutive_failures += 1
            logger.warning("투자지표 수집 실패 %d (%s): %r", year, day, exc)
            if consecutive_failures >= MAX_CONSECUTIVE_FAILURES:
                raise FailureRateExceeded(
                    f"투자지표 수집 연속 실패 {consecutive_failures}회, 마지막 에러 {year}: {exc!r}"
                ) from exc
            continue
        consecutive_failures = 0
        with connection() as conn:
            upsert_valuations(conn, stock_ids, valuations)
        loaded += len(valuations)

    logger.info(
        "투자지표 %d~%d: 연도 %d, 행 %d, 실패 %d", start_year, end_year, len(years), loaded, failed
    )
    check_failure_rate(failed, len(years))
    return loaded
