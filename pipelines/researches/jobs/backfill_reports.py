from __future__ import annotations

from datetime import date

from pipelines.common.clients.http import Blocked, HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.researches.extractors.naver import fetch_research, fetch_stock_researches
from pipelines.researches.models import Research
from pipelines.researches.repositories.researches import (
    select_existing_nids,
    upsert_researches,
)
from pipelines.researches.transformers.researches import (
    merge_detail,
    parse_research,
    with_body,
    within_years,
)
from pipelines.stocks.repositories.stocks import select_stock_ids

logger = get_logger(__name__)

LOOKBACK_YEARS = 2
PROGRESS_EVERY = 10


def today() -> date:
    return date.today()


def _fetch_details(client: HttpClient, rows: list[Research]) -> tuple[list[Research], int]:
    """리서치마다 상세를 받아 PDF·이전 목표주가를 채운다. 상세가 실패한 행은 돌려주지 않는다.

    목록 값만 저장하면 이미 있는 nid 로 걸러져 상세가 영영 빈다. 저장하지 않으면 다음 런이 새
    nid 로 잡아 통째로 다시 받는다."""
    merged, failed = [], 0
    for row in rows:
        try:
            merged.append(merge_detail(row, fetch_research(client, row.nid)))
        except (Blocked, NonRetryableError):
            raise
        except Exception as exc:
            failed += 1
            logger.warning("리서치 상세 실패(저장하지 않음) nid=%s: %r", row.nid, exc)
    return merged, failed


def backfill_reports(tickers: list[str]) -> int:
    """종목마다 최신 리서치 50건을 받아 LOOKBACK_YEARS 년 이내·미보유 nid 만 상세까지 받아 적재한다.
    상세에 실패한 리서치는 저장하지 않는다. 다음 런이 미보유 nid 로 다시 받는다.

    DAG는 select_backfill_tickers로 나눈 청크마다 mapped task로 이 함수를 부른다. 종목마다
    커밋하므로 차단(Blocked)이든 다른 예외든 중간에 멈춰도 그 전 종목들은 이미 적재돼 있다.
    종목 목록 실패율과 상세 실패율을 따로 판정한다. 둘 중 하나라도 10% 를 넘으면 실패한다.
    반환값은 적재(upsert)한 리서치 수.
    """
    with connection() as conn:
        stock_ids = select_stock_ids(conn, tickers)
    logger.info("리서치 백필 시작: 대상 %d, 최근 %d년", len(stock_ids), LOOKBACK_YEARS)

    loaded, failed, detail_failed, empty = 0, 0, 0, 0
    detail_tried = 0
    with HttpClient() as client:
        for i, ticker in enumerate(sorted(stock_ids), 1):
            try:
                rows = [parse_research(it) for it in fetch_stock_researches(client, ticker)]
            except (Blocked, NonRetryableError):
                raise
            except Exception as exc:
                failed += 1
                logger.warning("리서치 목록 실패 %s: %r", ticker, exc)
                continue
            rows = within_years(rows, LOOKBACK_YEARS, today())
            with connection() as conn:
                existing = select_existing_nids(conn, [r.nid for r in rows])
            rows = [r for r in rows if r.nid not in existing]
            if not rows:
                empty += 1
                continue
            detail_tried += len(rows)
            rows, n_failed = _fetch_details(client, rows)
            detail_failed += n_failed
            if rows:
                with connection() as conn:
                    upsert_researches(conn, stock_ids, with_body(rows))
            loaded += len(rows)
            if i % PROGRESS_EVERY == 0 or i == len(stock_ids):
                logger.info(
                    "진행 %d/%d: 적재 %d, 신규 없음 %d, 상세 실패 %d, 종목 실패 %d",
                    i,
                    len(stock_ids),
                    loaded,
                    empty,
                    detail_failed,
                    failed,
                )

    logger.info(
        "리서치 백필: 종목 %d, 적재 %d, 신규 없음 %d, 상세 실패 %d, 종목 실패 %d",
        len(stock_ids),
        loaded,
        empty,
        detail_failed,
        failed,
    )
    check_failure_rate(failed, len(stock_ids))
    check_failure_rate(detail_failed, detail_tried)
    return loaded
