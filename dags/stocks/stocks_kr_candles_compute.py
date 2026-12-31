from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, dag, task

from dags.common.retry_policies import DB_RETRY_POLICY, DEFAULT_RETRY_POLICY


@dag(
    dag_id="stocks_kr_candles_compute",
    start_date=datetime(2026, 1, 1),
    schedule=[Asset("etl://stocks/kr_candles_daily")],
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "kr", "asset"],
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_kr_candles_compute():
    @task(**DB_RETRY_POLICY)
    def compute_period_candles() -> None:
        from pipelines.stocks.jobs.compute_period_candles import (
            compute_period_candles,
            incremental_start,
        )

        compute_period_candles(start=incremental_start())

    @task(**DB_RETRY_POLICY)
    def compute_returns() -> int:
        from pipelines.stocks.jobs.compute_returns import compute_returns

        return compute_returns()

    compute_period_candles()
    compute_returns()


stocks_kr_candles_compute()
