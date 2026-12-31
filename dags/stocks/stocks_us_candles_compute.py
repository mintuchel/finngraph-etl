from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, dag, task

from dags.common.retry_policies import DB_RETRY_POLICY, DEFAULT_RETRY_POLICY


@dag(
    dag_id="stocks_us_candles_compute",
    start_date=datetime(2026, 1, 1),
    schedule=[Asset("etl://stocks/us_candles_daily")],
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "us", "asset"],
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_us_candles_compute():
    @task(**DB_RETRY_POLICY)
    def compute_period_candles() -> None:
        from pipelines.stocks.jobs.compute_period_candles import (
            compute_period_candles,
            incremental_start,
        )
        from pipelines.stocks.models import US_EXCHANGES

        compute_period_candles(start=incremental_start(US_EXCHANGES), exchanges=US_EXCHANGES)

    @task(**DB_RETRY_POLICY)
    def compute_returns() -> int:
        from pipelines.stocks.jobs.compute_returns import compute_returns
        from pipelines.stocks.models import US_EXCHANGES

        return compute_returns(exchanges=US_EXCHANGES)

    compute_period_candles()
    compute_returns()


stocks_us_candles_compute()
