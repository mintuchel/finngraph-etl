"""재무정보를 받을 회사를 청크로 나눈다.

재무 백필(손익·재무상태)이 mapped task 단위로 쓴다.
"""

from __future__ import annotations

from pipelines.common.chunks import CHUNK_SIZE, chunked
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import UpstreamDataMissing
from pipelines.common.logging import get_logger
from pipelines.companies.repositories.companies import (
    select_company_targets,
    select_company_targets_without_fundamentals,
)

logger = get_logger(__name__)


def company_ticker_chunks(refetch_all: bool = False, size: int = CHUNK_SIZE) -> list[list[str]]:
    """수집 대상 회사 중 재무정보가 없는 회사의 ticker를 size개씩 나눈다. DAG가 청크마다 mapped
    task를 만든다.

    새로 편입된 회사와 지난 런에서 아무것도 받지 못한 회사가 잡힌다. 모두 채워져 있으면 빈 목록이고,
    뒤 task는 skip 된다. refetch_all 이면 재무정보가 있어도 수집 대상 회사 전부를 나눈다.
    수집 대상 회사 자체가 없으면 앞 단계가 안 돈 것이므로 실패시킨다.
    """
    with connection() as conn:
        companies = select_company_targets(conn)
        if not companies:
            raise UpstreamDataMissing("대상 회사가 없다 — companies_kr_master_sync 를 먼저 실행")
        targets = companies if refetch_all else select_company_targets_without_fundamentals(conn)
    logger.info(
        "재무 백필 대상 %d / 수집 대상 %d (refetch_all=%s)",
        len(targets),
        len(companies),
        refetch_all,
    )
    tickers = sorted(t.ticker for t in targets)
    return chunked(tickers, size)
