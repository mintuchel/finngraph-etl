from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, Param, dag, task
from airflow.sdk.exceptions import AirflowSkipException

from dags.common.retry_policies import (
    CRAWLING_RETRY_POLICY,
    DB_RETRY_POLICY,
    DEFAULT_RETRY_POLICY,
)

stocks_candles_daily = Asset("etl://stocks/kr_candles_daily")


@dag(
    dag_id="stocks_kr_history_backfill",
    start_date=datetime(2026, 1, 1),
    schedule=[Asset("etl://stocks/kr_master")],
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "kr", "asset", "backfill"],
    params={
        "refetch_tickers": Param(
            default=[],
            type="array",
            items={"type": "string", "pattern": "^[0-9A-Z]{6}$"},
            title="다시 받을 종목 단축코드",
            description=(
                "비우면 과거 데이터가 부족한 종목만 받는다(자동 실행은 항상 이 값). "
                "넣으면 그 종목의 일봉 2년치와 2015년부터의 투자지표를 다시 받아 덮어쓴다. "
                "예: 005930"
            ),
        ),
    },
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_kr_history_backfill():
    @task
    def make_ticker_chunks(params: dict) -> list[list[str]]:
        from pipelines.stocks.jobs.ticker_chunks import history_ticker_chunks

        return history_ticker_chunks(params["refetch_tickers"] or None)

    @task(**CRAWLING_RETRY_POLICY, max_active_tis_per_dag=1)
    def backfill_daily_candles(tickers: list[str], params: dict) -> int:
        from pipelines.stocks.jobs.backfill_daily_candles import backfill_daily_candles, today
        from pipelines.stocks.transformers.candles import default_start

        start = default_start(today()) if params["refetch_tickers"] else None
        return backfill_daily_candles(tickers=tickers, start=start)

    @task(**DB_RETRY_POLICY, trigger_rule="none_failed")
    def compute_period_candles(params: dict) -> int:
        from pipelines.stocks.jobs.compute_period_candles import backfill_period_candles

        computed = backfill_period_candles(params["refetch_tickers"] or None)
        if not computed:
            raise AirflowSkipException("기간봉을 채울 종목이 없다")
        return computed

    @task(outlets=[stocks_candles_daily])
    def publish_candles_daily(computed: int, params: dict, outlet_events=None) -> int:
        from pipelines.stocks.jobs.backfill_daily_candles import today
        from pipelines.stocks.transformers.candles import default_start
        from pipelines.themes.jobs.incremental_starts import CHANGED_FROM

        if params["refetch_tickers"]:
            start = default_start(today())
            outlet_events[stocks_candles_daily].extra = {CHANGED_FROM: start.isoformat()}
        return computed

    @task(**DB_RETRY_POLICY, trigger_rule="none_failed")
    def select_valuation_tickers(params: dict) -> list[str]:
        from pipelines.stocks.jobs.collect_annual_valuations import tickers_without_valuations

        tickers = params["refetch_tickers"] or tickers_without_valuations()
        if not tickers:
            raise AirflowSkipException("투자지표를 채울 종목이 없다")
        return tickers

    @task(**CRAWLING_RETRY_POLICY)
    def collect_annual_valuations(tickers: list[str]) -> int:
        from pipelines.stocks.jobs.collect_annual_valuations import collect_annual_valuations

        return collect_annual_valuations(tickers=tickers)

    candles = backfill_daily_candles.expand(tickers=make_ticker_chunks())
    computed = compute_period_candles()
    valuation_tickers = select_valuation_tickers()
    candles >> [computed, valuation_tickers]
    publish_candles_daily(computed)
    collect_annual_valuations(valuation_tickers)


stocks_kr_history_backfill()
