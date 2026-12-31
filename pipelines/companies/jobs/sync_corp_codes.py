from __future__ import annotations

from pipelines.common.clients.http import HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.config import get_settings
from pipelines.common.failures import ConfigError
from pipelines.common.logging import get_logger
from pipelines.companies.extractors.dart import fetch_corp_code_zip
from pipelines.companies.repositories.companies import link_stocks, upsert_companies
from pipelines.companies.transformers.dart import parse_corp_codes
from pipelines.stocks.repositories.stocks import select_collect_target_ids

logger = get_logger(__name__)


def _fetch(api_key: str) -> bytes:
    with HttpClient() as client:
        return fetch_corp_code_zip(client, api_key)


def sync_corp_codes() -> int:
    """수집 대상 종목(KRX300·KOSDAQ150)의 DART 법인만 companies에 만들고 stock_id를 잇는다.

    corpCode에는 폐지 종목 코드도 남아 있으므로, 상장 여부는 stocks(KIS 마스터)로 거른다.
    지수에서 빠진 종목의 회사 행은 지우지 않는다.
    """
    api_key = get_settings().dart_api_key
    if not api_key:
        raise ConfigError("DART_API_KEY가 비어 있다")

    corps = parse_corp_codes(_fetch(api_key))

    with connection() as conn:
        tickers = set(select_collect_target_ids(conn))
        listed = [corp for corp in corps if corp.stock_code in tickers]
        upsert_companies(conn, listed)
        link_stocks(conn, listed)

    logger.info(
        "corpCode %d건 중 수집 대상 종목 매칭 %d건, 미매칭 종목 %d건",
        len(corps),
        len(listed),
        len(tickers) - len(listed),
    )
    return len(listed)
