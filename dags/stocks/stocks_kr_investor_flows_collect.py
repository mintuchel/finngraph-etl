from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag, task

from dags.common.retry_policies import CRAWLING_RETRY_POLICY, DEFAULT_RETRY_POLICY


@dag(
    dag_id="stocks_kr_investor_flows_collect",
    start_date=datetime(2026, 1, 1),
    schedule="30 18 * * 1-5",
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "kr", "daily"],
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_kr_investor_flows_collect():
    @task
    def make_ticker_chunks() -> list[list[str]]:
        from pipelines.stocks.jobs.ticker_chunks import ticker_chunks

        return ticker_chunks()

    @task(**CRAWLING_RETRY_POLICY, max_active_tis_per_dag=1)
    def collect_investor_flows(tickers: list[str]) -> int:
        from pipelines.stocks.jobs.collect_investor_flows import collect_investor_flows

        return collect_investor_flows(tickers=tickers, incremental=True)

    collect_investor_flows.expand(tickers=make_ticker_chunks())


stocks_kr_investor_flows_collect()
