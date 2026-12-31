from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, Param, dag, task

from dags.common.retry_policies import (
    CRAWLING_RETRY_POLICY,
    DB_RETRY_POLICY,
    DEFAULT_RETRY_POLICY,
)

stocks_candles_daily = Asset("etl://stocks/kr_candles_daily")


@dag(
    dag_id="stocks_kr_candles_daily_refresh",
    start_date=datetime(2026, 1, 1),
    schedule="30 8 * * 1-5",
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "kr", "daily"],
    params={
        "start_date": Param(
            default=None,
            type=["string", "null"],
            format="date",
            title="시작일",
            description=(
                "비우면 30일 전(자동 실행은 항상 이 값). 이날부터 어제까지 수집 대상 전 종목의 "
                "일봉을 다시 받아 덮어쓴다"
            ),
        ),
    },
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_kr_candles_daily_refresh():
    @task
    def resolve_start(params: dict) -> str:
        from datetime import date

        from pipelines.stocks.jobs.backfill_daily_candles import resolve_start

        value = params["start_date"]
        return resolve_start(date.fromisoformat(value) if value else None).isoformat()

    @task
    def make_ticker_chunks() -> list[list[str]]:
        from pipelines.stocks.jobs.ticker_chunks import ticker_chunks

        return ticker_chunks()

    @task(**CRAWLING_RETRY_POLICY, max_active_tis_per_dag=1)
    def backfill_daily_candles(tickers: list[str], start: str) -> int:
        from datetime import date

        from pipelines.stocks.jobs.backfill_daily_candles import backfill_daily_candles

        return backfill_daily_candles(tickers=tickers, start=date.fromisoformat(start))

    @task(**DB_RETRY_POLICY)
    def compute_period_candles(start: str) -> None:
        from datetime import date

        from pipelines.stocks.jobs.compute_period_candles import compute_period_candles

        compute_period_candles(start=date.fromisoformat(start))

    @task(outlets=[stocks_candles_daily])
    def publish_candles_daily(start: str, outlet_events=None) -> None:
        from pipelines.themes.jobs.incremental_starts import CHANGED_FROM

        outlet_events[stocks_candles_daily].extra = {CHANGED_FROM: start}

    start = resolve_start()
    candles = backfill_daily_candles.partial(start=start).expand(tickers=make_ticker_chunks())
    candles >> compute_period_candles(start) >> publish_candles_daily(start)


stocks_kr_candles_daily_refresh()
