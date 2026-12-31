from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag, task

from dags.common.retry_policies import CRAWLING_RETRY_POLICY, DEFAULT_RETRY_POLICY


@dag(
    dag_id="stocks_us_valuations_annual_collect",
    start_date=datetime(2026, 1, 1),
    # 회사마다 결산월이 달라 국내처럼 1년에 한 번 받을 수 없다.
    schedule="0 9 * * 0",
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "us", "weekly"],
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_us_valuations_annual_collect():
    @task(**CRAWLING_RETRY_POLICY)
    def collect_us_annual_valuations() -> int:
        from pipelines.stocks.jobs.collect_us_annual_valuations import (
            collect_us_annual_valuations,
        )

        return collect_us_annual_valuations()

    collect_us_annual_valuations()


stocks_us_valuations_annual_collect()
