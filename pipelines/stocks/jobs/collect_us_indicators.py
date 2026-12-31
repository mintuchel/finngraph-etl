from __future__ import annotations

from pipelines.common.clients.http import Blocked, HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.clients.yahoo import KrwRates
from pipelines.common.failures import NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.stocks.extractors.naver_us import fetch_annual_ratios, fetch_basic
from pipelines.stocks.repositories.stocks import select_us_stock_ids, update_us_snapshots
from pipelines.stocks.transformers.us import snapshot_in_krw, to_us_snapshot
from pipelines.stocks.transformers.us_valuations import financial_currency
from pipelines.stocks.us_targets import fetch_us_stocks

logger = get_logger(__name__)

PROGRESS_EVERY = 50


def collect_us_indicators() -> int:
    """stocks 의 미국 종목마다 최신 값(원화 시총·등락률·PER·EPS·PBR·BPS·ROE·52주·배당·상장주식수)을
    네이버 해외주식 basic 으로 쓴다. EPS·BPS·DPS 는 원화로 바꿔 넣는다. ADR 의 EPS·BPS 는
    재무제표 통화로 오므로 그 통화를 연도별 투자지표 응답에서 읽는다.

    reutersCode 는 목록 API 를 다시 받아 얻는다. 종목을 하나씩 받아 받는 즉시 커밋한다.
    차단이든 다른 예외든 중간에 멈춰도 그 전 종목들은 이미 커밋돼 있다.
    """
    with connection() as conn:
        stock_ids = select_us_stock_ids(conn)
    loaded, failed = 0, 0
    rates = KrwRates()
    usd_rate = rates.get("USD")
    with HttpClient() as client:
        stocks = fetch_us_stocks(client)
        targets = [s for s in stocks if (s.exchange, s.ticker) in stock_ids]
        logger.info(
            "미국 투자지표 수집 시작: 대상 %d (stocks 에 없는 종목 %d)",
            len(targets),
            len(stocks) - len(targets),
        )
        for i, stock in enumerate(targets, 1):
            try:
                basic = fetch_basic(client, stock.reuters_code)
                currency = financial_currency(fetch_annual_ratios(client, stock.reuters_code))
                snapshot = snapshot_in_krw(
                    to_us_snapshot(basic, stock.exchange, stock.ticker),
                    financial_rate=rates.get(currency) if currency else None,
                    usd_rate=usd_rate,
                )
            except (Blocked, NonRetryableError):
                raise
            except Exception as exc:
                failed += 1
                logger.warning("미국 투자지표 수집 실패 %s: %r", stock.reuters_code, exc)
                continue
            with connection() as conn:
                update_us_snapshots(conn, stock_ids, [snapshot])
            loaded += 1
            if i % PROGRESS_EVERY == 0 or i == len(targets):
                logger.info("진행 %d/%d: 지표 %d, 실패 %d", i, len(targets), loaded, failed)

    logger.info("미국 투자지표: 종목 %d, 지표 %d, 실패 %d", len(targets), loaded, failed)
    check_failure_rate(failed, len(targets))
    return loaded
