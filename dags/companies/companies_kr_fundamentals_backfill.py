from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, Param, dag, task

from dags.common.retry_policies import (
    API_RETRY_POLICY,
    CRAWLING_RETRY_POLICY,
    DB_RETRY_POLICY,
    DEFAULT_RETRY_POLICY,
)


@dag(
    dag_id="companies_kr_fundamentals_backfill",
    start_date=datetime(2026, 1, 1),
    schedule=[Asset("etl://companies/kr_master")],
    catchup=False,
    max_active_runs=1,
    tags=["companies", "kr", "asset", "backfill"],
    params={
        "refetch_all": Param(
            default=False,
            type="boolean",
            title="전체 회사 다시 받기",
            description=(
                "끄면 재무정보가 없는 회사만 받는다(자동 실행은 항상 이 값). "
                "켜면 수집 대상 회사 전체를 2015년부터 다시 받아 덮어쓴다"
            ),
        ),
    },
    default_args=DEFAULT_RETRY_POLICY,
)
def companies_kr_fundamentals_backfill():
    @task
    def make_company_chunks(params: dict) -> list[list[str]]:
        from pipelines.companies.jobs.company_chunks import company_ticker_chunks

        return company_ticker_chunks(refetch_all=params["refetch_all"])

    @task(**CRAWLING_RETRY_POLICY, max_active_tis_per_dag=1)
    def backfill_income_statements(tickers: list[str]) -> int:
        from pipelines.companies.jobs.backfill_income_statements import backfill_income_statements

        return backfill_income_statements(tickers=tickers)

    @task(**API_RETRY_POLICY, max_active_tis_per_dag=1)
    def backfill_balance_sheets(tickers: list[str]) -> int:
        from pipelines.companies.jobs.backfill_balance_sheets import backfill_balance_sheets

        return backfill_balance_sheets(tickers=tickers)

    @task(**DB_RETRY_POLICY)
    def compute_debt_ratios() -> None:
        from pipelines.companies.jobs.compute_debt_ratios import compute_debt_ratios

        compute_debt_ratios()

    chunks = make_company_chunks()
    income = backfill_income_statements.expand(tickers=chunks)
    balance = backfill_balance_sheets.expand(tickers=chunks)
    [income, balance] >> compute_debt_ratios()


companies_kr_fundamentals_backfill()
