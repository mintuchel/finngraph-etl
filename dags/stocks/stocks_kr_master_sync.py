from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, dag, task

from dags.common.retry_policies import API_RETRY_POLICY, DEFAULT_RETRY_POLICY

stocks_master = Asset("etl://stocks/kr_master")


@dag(
    dag_id="stocks_kr_master_sync",
    start_date=datetime(2026, 1, 1),
    schedule="0 8 * * 1-5",
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "kr", "daily"],
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_kr_master_sync():
    @task(**API_RETRY_POLICY, outlets=[stocks_master])
    def sync_master() -> int:
        from pipelines.stocks.jobs.sync_master import sync_master

        return sync_master()

    sync_master()


stocks_kr_master_sync()
