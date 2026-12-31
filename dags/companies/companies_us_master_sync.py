from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, dag, task

from dags.common.retry_policies import CRAWLING_RETRY_POLICY, DEFAULT_RETRY_POLICY


@dag(
    dag_id="companies_us_master_sync",
    start_date=datetime(2026, 1, 1),
    schedule=[Asset("etl://stocks/us_master")],
    catchup=False,
    max_active_runs=1,
    tags=["companies", "us", "asset"],
    default_args=DEFAULT_RETRY_POLICY,
)
def companies_us_master_sync():
    @task(**CRAWLING_RETRY_POLICY)
    def collect_us_profiles() -> int:
        from pipelines.companies.jobs.collect_us_profiles import collect_us_profiles

        return collect_us_profiles()

    collect_us_profiles()


companies_us_master_sync()
