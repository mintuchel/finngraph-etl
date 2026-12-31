from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import dag, task

from dags.common.retry_policies import DB_RETRY_POLICY, DEFAULT_RETRY_POLICY


@dag(
    dag_id="stocks_kr_valuations_annual_collect",
    start_date=datetime(2026, 1, 1),
    schedule="0 9 2 1 *",
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "kr", "yearly"],
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_kr_valuations_annual_collect():
    @task(**DB_RETRY_POLICY)
    def resolve_start_year() -> int:
        from pipelines.stocks.jobs.collect_annual_valuations import incremental_start_year

        return incremental_start_year()

    @task(retries=2, retry_delay=timedelta(hours=1))
    def collect_annual_valuations(start_year: int) -> int:
        from pipelines.stocks.jobs.collect_annual_valuations import collect_annual_valuations

        return collect_annual_valuations(start_year=start_year)

    collect_annual_valuations(resolve_start_year())


stocks_kr_valuations_annual_collect()
