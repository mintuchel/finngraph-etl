from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, dag, task

from dags.common.retry_policies import (
    API_RETRY_POLICY,
    CRAWLING_RETRY_POLICY,
    DEFAULT_RETRY_POLICY,
)

companies_master = Asset("etl://companies/kr_master")


@dag(
    dag_id="companies_kr_master_sync",
    start_date=datetime(2026, 1, 1),
    schedule=[Asset("etl://stocks/kr_master")],
    catchup=False,
    max_active_runs=1,
    tags=["companies", "kr", "asset"],
    default_args=DEFAULT_RETRY_POLICY,
)
def companies_kr_master_sync():
    @task(**API_RETRY_POLICY, outlets=[companies_master])
    def sync_corp_codes() -> int:
        from pipelines.companies.jobs.sync_corp_codes import sync_corp_codes

        return sync_corp_codes()

    @task(**CRAWLING_RETRY_POLICY)
    def collect_descriptions() -> int:
        from pipelines.companies.jobs.collect_descriptions import collect_descriptions

        return collect_descriptions()

    sync_corp_codes() >> collect_descriptions()


companies_kr_master_sync()
