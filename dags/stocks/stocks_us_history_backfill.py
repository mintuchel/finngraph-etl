from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, Param, dag, task
from airflow.sdk.exceptions import AirflowSkipException

from dags.common.retry_policies import (
    CRAWLING_RETRY_POLICY,
    DB_RETRY_POLICY,
    DEFAULT_RETRY_POLICY,
)

stocks_us_candles_daily = Asset("etl://stocks/us_candles_daily")


@dag(
    dag_id="stocks_us_history_backfill",
    start_date=datetime(2026, 1, 1),
    schedule=[Asset("etl://stocks/us_master")],
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "us", "asset", "backfill"],
    params={
        "refetch_tickers": Param(
            default=[],
            type="array",
            items={"type": "string", "pattern": "^[A-Z][A-Z0-9. -]*$"},
            title="다시 받을 종목 티커",
            description=(
                "비우면 과거 일봉이 부족한 종목만 받는다(자동 실행은 항상 이 값). "
                "넣으면 그 종목의 일봉 2년치를 다시 받아 덮어쓴다. 예: NVDA"
            ),
        ),
    },
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_us_history_backfill():
    @task(**CRAWLING_RETRY_POLICY)
    def backfill_daily_candles(params: dict) -> int:
        from pipelines.stocks.jobs.us_daily_candles import backfill_us_daily_candles

        return backfill_us_daily_candles(params["refetch_tickers"] or None)

    @task(**DB_RETRY_POLICY)
    def compute_period_candles(params: dict) -> int:
        from pipelines.stocks.jobs.compute_period_candles import backfill_period_candles
        from pipelines.stocks.models import US_EXCHANGES

        computed = backfill_period_candles(params["refetch_tickers"] or None, US_EXCHANGES)
        if not computed:
            raise AirflowSkipException("기간봉을 채울 종목이 없다")
        return computed

    @task(outlets=[stocks_us_candles_daily])
    def publish_candles_daily(computed: int) -> int:
        return computed

    computed = compute_period_candles()
    backfill_daily_candles() >> computed
    publish_candles_daily(computed)


stocks_us_history_backfill()
