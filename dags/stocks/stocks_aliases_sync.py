from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, dag, task

from dags.common.retry_policies import DB_RETRY_POLICY, DEFAULT_RETRY_POLICY


@dag(
    dag_id="stocks_aliases_sync",
    start_date=datetime(2026, 1, 1),
    schedule=Asset("etl://stocks/kr_master") | Asset("etl://stocks/us_master"),
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "kr", "us", "asset"],
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_aliases_sync():
    @task(**DB_RETRY_POLICY)
    def sync_aliases() -> int:
        from pipelines.stocks.jobs.sync_aliases import sync_aliases

        return sync_aliases()

    sync_aliases()


stocks_aliases_sync()
