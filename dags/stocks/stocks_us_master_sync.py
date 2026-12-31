from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, dag, task

from dags.common.retry_policies import CRAWLING_RETRY_POLICY, DEFAULT_RETRY_POLICY

us_master = Asset("etl://stocks/us_master")


@dag(
    dag_id="stocks_us_master_sync",
    start_date=datetime(2026, 1, 1),
    schedule="0 8 * * 2-6",
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "us", "daily"],
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_us_master_sync():
    @task(**CRAWLING_RETRY_POLICY)
    def sync_us_master() -> int:
        from pipelines.stocks.jobs.sync_us_master import sync_us_master

        return sync_us_master()

    @task(**CRAWLING_RETRY_POLICY, outlets=[us_master])
    def collect_us_indicators() -> int:
        from pipelines.stocks.jobs.collect_us_indicators import collect_us_indicators

        return collect_us_indicators()

    sync_us_master() >> collect_us_indicators()


stocks_us_master_sync()
