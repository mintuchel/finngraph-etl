from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag, task

from dags.common.retry_policies import CRAWLING_RETRY_POLICY, DEFAULT_RETRY_POLICY


@dag(
    dag_id="researches_reports_collect",
    start_date=datetime(2026, 1, 1),
    schedule="10 18 * * 1-5",
    catchup=False,
    max_active_runs=1,
    tags=["researches", "kr", "daily"],
    default_args=DEFAULT_RETRY_POLICY,
)
def researches_reports_collect():
    @task(**CRAWLING_RETRY_POLICY)
    def collect_reports() -> int:
        from pipelines.researches.jobs.collect_reports import collect_reports, incremental_since

        return collect_reports(since=incremental_since())

    collect_reports()


researches_reports_collect()
