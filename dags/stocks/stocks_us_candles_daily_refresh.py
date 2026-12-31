from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, Param, dag, task

from dags.common.retry_policies import (
    CRAWLING_RETRY_POLICY,
    DB_RETRY_POLICY,
    DEFAULT_RETRY_POLICY,
)

stocks_us_candles_daily = Asset("etl://stocks/us_candles_daily")


@dag(
    dag_id="stocks_us_candles_daily_refresh",
    start_date=datetime(2026, 1, 1),
    schedule="30 8 * * 2-6",
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "us", "daily"],
    params={
        "start_date": Param(
            default=None,
            type=["string", "null"],
            format="date",
            title="시작일",
            description=(
                "비우면 10일 전(자동 실행은 항상 이 값). 이날부터 미국 전 종목의 일봉을 다시 받아 "
                "덮어쓴다. 그 사이 주식 분할이 있던 종목은 2년치를 다시 받는다"
            ),
        ),
    },
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_us_candles_daily_refresh():
    @task
    def resolve_start(params: dict) -> str:
        from datetime import date

        from pipelines.stocks.jobs.us_daily_candles import resolve_us_start

        value = params["start_date"]
        return resolve_us_start(date.fromisoformat(value) if value else None).isoformat()

    @task(**CRAWLING_RETRY_POLICY)
    def refresh_daily_candles(start: str) -> list[str]:
        from datetime import date

        from pipelines.stocks.jobs.us_daily_candles import refresh_us_daily_candles

        return refresh_us_daily_candles(date.fromisoformat(start))

    @task(**DB_RETRY_POLICY)
    def compute_period_candles(start: str, split_tickers: list[str]) -> None:
        from datetime import date

        from pipelines.stocks.jobs.compute_period_candles import (
            backfill_period_candles,
            compute_period_candles,
        )
        from pipelines.stocks.models import US_EXCHANGES

        compute_period_candles(start=date.fromisoformat(start), exchanges=US_EXCHANGES)
        if split_tickers:
            backfill_period_candles(split_tickers, US_EXCHANGES)

    @task(outlets=[stocks_us_candles_daily])
    def publish_candles_daily() -> None:
        return None

    start = resolve_start()
    split_tickers = refresh_daily_candles(start)
    compute_period_candles(start, split_tickers) >> publish_candles_daily()


stocks_us_candles_daily_refresh()
