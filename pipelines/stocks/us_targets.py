"""미국 수집 대상 종목 목록. 목록 API 호출(extractors)과 정제(transformers)를 묶는다.

마스터 동기화(sync_us_master)와 종목별 호출 잡(collect_us_indicators·companies 의
collect_us_profiles)이 같이 쓴다. 종목별 잡은 reutersCode 를 얻으려고 이 목록을 다시 받는다.
"""

from __future__ import annotations

from pipelines.common.clients.http import HttpClient
from pipelines.stocks.extractors.naver_us import (
    MARKET_EXCHANGES,
    fetch_market_top,
    fetch_popular,
)
from pipelines.stocks.models import UsStock
from pipelines.stocks.transformers.blocked import drop_blocked, load_blocked_tickers
from pipelines.stocks.transformers.us import load_pinned_us_stocks, to_us_stocks


def fetch_us_stocks(client: HttpClient) -> list[UsStock]:
    """수집 대상 미국 종목: 나스닥 시총 상위 100 + 인기 종목 100 (NASDAQ·NYSE 주식만,
    ETF·AMEX 제외)
    + data/us_pinned_stocks.csv 의 고정 종목. reutersCode 로 중복을 제거한다.
    data/blocked_tickers.csv 의 종목은 뺀다 (고정 종목에 있어도 금지가 이긴다).
    """
    market_rows: list[dict] = []
    for exchange in MARKET_EXCHANGES:
        market_rows.extend(fetch_market_top(client, exchange))
    stocks = to_us_stocks(market_rows, fetch_popular(client), load_pinned_us_stocks())
    return drop_blocked(stocks, load_blocked_tickers())
