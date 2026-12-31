from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, dag, task
from airflow.sdk.exceptions import AirflowSkipException

from dags.common.retry_policies import CRAWLING_RETRY_POLICY, DEFAULT_RETRY_POLICY


@dag(
    dag_id="researches_reports_backfill",
    start_date=datetime(2026, 1, 1),
    schedule=[Asset("etl://stocks/kr_master")],
    catchup=False,
    max_active_runs=1,
    tags=["researches", "kr", "asset", "backfill"],
    default_args=DEFAULT_RETRY_POLICY,
)
def researches_reports_backfill():
    @task
    def select_backfill_tickers(dag_run=None) -> list[list[str]]:
        from pipelines.researches.jobs.select_backfill_tickers import select_backfill_tickers

        chunks = select_backfill_tickers(all_tickers=dag_run.run_type == "manual")
        if not chunks:
            raise AirflowSkipException("리서치가 없는 종목이 없다")
        return chunks

    @task(**CRAWLING_RETRY_POLICY, max_active_tis_per_dag=1)
    def backfill_reports(tickers: list[str]) -> int:
        from pipelines.researches.jobs.backfill_reports import backfill_reports

        return backfill_reports(tickers)

    backfill_reports.expand(tickers=select_backfill_tickers())


researches_reports_backfill()
