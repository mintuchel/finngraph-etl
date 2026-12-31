"""당일 시세 수집 — 네이버 폴링 시세를 100종목씩 묶어 받아 당일 일봉(stock_candles_daily
upsert)과 stocks 의 등락률·시총을 쓴다.

종목마다 치던 종목 상세 대신 쓴다. 종목 상세(collect_indicators)는 폴링 시세에 없는 투자지표만
남는다. 수집 대상 360종목이 호출 4번이라 청크 mapped
task 가 필요 없고, 배치마다 커밋하므로 중간에 차단돼도 그 전 배치는 적재돼 있다.
"""

from __future__ import annotations

from pipelines.common.clients.http import Blocked, HttpClient
from pipelines.common.clients.postgres import connection
from pipelines.common.failures import NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.stocks.extractors.naver import QUOTES_BATCH_SIZE, fetch_quotes
from pipelines.stocks.repositories.stock_candles_daily import upsert_daily_candles
from pipelines.stocks.repositories.stocks import select_collect_target_ids, update_quotes
from pipelines.stocks.transformers.quotes import to_candle, to_quote

logger = get_logger(__name__)


def collect_quotes(tickers: list[str] | None = None, batch_size: int = QUOTES_BATCH_SIZE) -> int:
    """수집 대상(KRX300·KOSDAQ150) 종목의 당일 일봉과 등락률·시총을 갱신한다. 적재한 봉 수를
    돌려준다.

    배치 호출이 실패하면(차단 제외) 그 배치 종목 전부를 실패로 세고 다음 배치로 간다. 응답에
    빠진 종목과 변환 실패도 종목 단위 실패다. 실패율이 임계치를 넘으면 끝에 예외를 던진다.
    """
    with connection() as conn:
        stock_ids = select_collect_target_ids(conn, tickers)
    targets = sorted(stock_ids)
    logger.info("시세 수집 시작: 대상 %d, 배치 %d", len(targets), batch_size)

    loaded, halted, failed = 0, 0, 0
    with HttpClient() as client:
        for start in range(0, len(targets), batch_size):
            batch = targets[start : start + batch_size]
            try:
                datas = fetch_quotes(client, batch)
            except (Blocked, NonRetryableError):
                raise
            except Exception as exc:
                failed += len(batch)
                logger.warning("시세 배치 호출 실패 %s~%s: %r", batch[0], batch[-1], exc)
                continue

            by_ticker = {d.get("itemCode"): d for d in datas}
            candles, quotes = [], []
            for ticker in batch:
                data = by_ticker.get(ticker)
                if data is None:
                    failed += 1
                    logger.warning("시세 응답 없음 %s", ticker)
                    continue
                try:
                    candle, quote = to_candle(data, ticker), to_quote(data, ticker)
                except Exception as exc:
                    failed += 1
                    logger.warning("시세 변환 실패 %s: %r", ticker, exc)
                    continue
                quotes.append(quote)
                if candle is None:
                    halted += 1
                    logger.info("일봉 없음 %s (거래정지로 체결 없음)", ticker)
                    continue
                candles.append(candle)

            with connection() as conn:
                if candles:
                    upsert_daily_candles(conn, stock_ids, candles)
                if quotes:
                    update_quotes(conn, stock_ids, quotes)
            loaded += len(candles)
            logger.info(
                "진행 %d/%d: 일봉 %d, 거래정지 %d, 실패 %d",
                min(start + batch_size, len(targets)),
                len(targets),
                loaded,
                halted,
                failed,
            )

    logger.info(
        "시세: 종목 %d, 일봉 %d, 거래정지 %d, 실패 %d", len(targets), loaded, halted, failed
    )
    check_failure_rate(failed, len(targets))
    return loaded
