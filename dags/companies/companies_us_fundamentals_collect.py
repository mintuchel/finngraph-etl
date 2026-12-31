from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag, task

from dags.common.retry_policies import (
    CRAWLING_RETRY_POLICY,
    DB_RETRY_POLICY,
    DEFAULT_RETRY_POLICY,
)


@dag(
    dag_id="companies_us_fundamentals_collect",
    start_date=datetime(2026, 1, 1),
    schedule="0 10 * * 0",
    catchup=False,
    max_active_runs=1,
    tags=["companies", "us", "weekly"],
    default_args=DEFAULT_RETRY_POLICY,
)
def companies_us_fundamentals_collect():
    @task(**CRAWLING_RETRY_POLICY)
    def collect_us_fundamentals() -> int:
        from pipelines.companies.jobs.collect_us_fundamentals import collect_us_fundamentals

        return collect_us_fundamentals()

    @task(**DB_RETRY_POLICY)
    def compute_debt_ratios() -> None:
        from pipelines.companies.jobs.compute_debt_ratios import compute_debt_ratios

        compute_debt_ratios()

    collect_us_fundamentals() >> compute_debt_ratios()


companies_us_fundamentals_collect()
