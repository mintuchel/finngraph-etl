from __future__ import annotations

from datetime import date, timedelta

from pipelines.common.clients.http import Blocked, HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.researches.extractors.naver import fetch_recent_researches, fetch_research
from pipelines.researches.models import Research
from pipelines.researches.repositories.researches import (
    select_existing_nids,
    select_latest_write_date,
    upsert_researches,
)
from pipelines.researches.transformers.researches import merge_detail, parse_research, with_body
from pipelines.stocks.repositories.stocks import select_stock_ids

logger = get_logger(__name__)

MAX_PAGES = 20
COMMIT_BATCH = 50
OVERLAP = timedelta(days=1)


def today() -> date:
    return date.today()


def incremental_since() -> date:
    """정시 DAG 의 since — researches 의 가장 최신 작성일 하루 앞.

    DAG 가 며칠 멈췄다 돌면 그 사이를 이어 받는다. 한 번에 읽는 양은 MAX_PAGES 가 막는다. 테이블이
    비어 있으면 어제다(과거분은 백필 DAG 가 채운다).
    """
    with connection() as conn:
        latest = select_latest_write_date(conn)
    return (latest or today()) - OVERLAP


def _list_since(client: HttpClient, since: date) -> list[Research]:
    """전체 피드를 최신순으로 넘기며 since 이후 리서치(목록 값)를 모은다. 적재는 하지 않는다."""
    listed: list[Research] = []
    for index in range(MAX_PAGES):
        items, has_next = fetch_recent_researches(client, index)
        rows = [parse_research(it) for it in items]
        cut = next((i for i, r in enumerate(rows) if r.write_date < since), None)
        listed.extend(rows if cut is None else rows[:cut])
        if cut is not None or not has_next or not items:
            break
    else:
        logger.warning(
            "페이지 상한 %d 에 도달해 멈춤. since=%s 까지 다 읽지 못했을 수 있다",
            MAX_PAGES,
            since,
        )
    return listed


def collect_reports(since: date | None = None) -> int:
    """전 종목 리서치 피드에서 since 이후 리서치를 적재한다.

    - since 기본값은 어제. 정시 DAG 는 incremental_since() 를 넘긴다.
    - stocks 에 들어온 국내 종목(KOSPI·KOSDAQ)의 리서치만 남긴다(select_stock_ids). 미국 종목과
      stocks 에 없는 종목은 버린다. 이미 있는 nid 는 상세를 받지 않는다.
    - 상세에 실패한 리서치는 저장하지 않고 센다. 목록 값만 넣어 두면 이미 있는 nid 로 걸러져
      상세가 영영 비기 때문이다. 저장하지 않은 리서치는 다음 런의 목록에 다시 나오면 새 nid 로
      잡혀 통째로 다시 받는다. 상세 실패율이 10% 를 넘으면 적재를 마친 뒤 실패한다.
    - 목록을 since 까지 먼저 다 읽고, 상세 조회와 적재는 오래된 것부터 COMMIT_BATCH 건씩 한다.
      최신부터 적재하면 중간에 차단됐을 때 가장 최신 작성일이 오늘이 되어 남은 공백이 가려진다.
      목록 단계에서 차단되면 아무것도 적재하지 않고, 적재 단계에서 차단되면 앞 배치는 남는다.
    - 이미 가진 최신 작성일이 since 이후인데 피드가 비어 있으면 실패한다. 가진 리서치조차 나오지
      않은 것이라 신규 0건이 아니라 피드 이상(응답 형식 변경 등)이다.
    - 반환값은 적재한 리서치 수.
    """
    since = since or today() - OVERLAP

    with connection() as conn:
        stock_ids = select_stock_ids(conn)
        latest = select_latest_write_date(conn)
    logger.info("리서치 수집 시작: since=%s, 종목 %d", since, len(stock_ids))

    loaded, detail_failed = 0, 0
    with HttpClient() as client:
        listed = _list_since(client, since)
        if not listed and latest is not None and latest >= since:
            raise RuntimeError(
                f"리서치 피드가 비어 있다 — {latest} 자 리서치를 이미 갖고 있어 since={since}"
                " 이후가 0건일 수 없다. 네이버 응답을 확인한다"
            )
        known = [r for r in listed if r.ticker in stock_ids]
        with connection() as conn:
            existing = select_existing_nids(conn, [r.nid for r in known])
        fresh = sorted(
            (r for r in known if r.nid not in existing), key=lambda r: (r.write_date, r.nid)
        )
        logger.info(
            "목록 %d건: 신규 %d, 보유 %d, 미등록 종목 %d",
            len(listed),
            len(fresh),
            len(existing),
            len(listed) - len(known),
        )

        for start in range(0, len(fresh), COMMIT_BATCH):
            merged: list[Research] = []
            for row in fresh[start : start + COMMIT_BATCH]:
                try:
                    merged.append(merge_detail(row, fetch_research(client, row.nid)))
                except (Blocked, NonRetryableError):
                    raise
                except Exception as exc:
                    detail_failed += 1
                    logger.warning("리서치 상세 실패(저장하지 않음) nid=%s: %r", row.nid, exc)
            if not merged:
                continue
            with connection() as conn:
                upsert_researches(conn, stock_ids, with_body(merged))
            loaded += len(merged)
            logger.info(
                "진행 %d/%d (작성일 %s 까지)",
                min(start + COMMIT_BATCH, len(fresh)),
                len(fresh),
                merged[-1].write_date,
            )

    logger.info(
        "리서치 수집: 적재 %d, 이미 있음 %d, 미등록 종목 %d, 상세 실패 %d",
        loaded,
        len(existing),
        len(listed) - len(known),
        detail_failed,
    )
    check_failure_rate(detail_failed, len(fresh))
    return loaded
