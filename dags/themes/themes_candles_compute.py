from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, dag, task

from dags.common.retry_policies import DB_RETRY_POLICY, DEFAULT_RETRY_POLICY


@dag(
    dag_id="themes_candles_compute",
    start_date=datetime(2026, 1, 1),
    schedule=[Asset("etl://stocks/kr_candles_daily")],
    catchup=False,
    max_active_runs=1,
    tags=["themes", "kr", "asset"],
    default_args=DEFAULT_RETRY_POLICY,
)
def themes_candles_compute():
    @task(**DB_RETRY_POLICY)
    def resolve_starts(triggering_asset_events=None) -> dict:
        from pipelines.themes.jobs.incremental_starts import (
            earliest_changed_from,
            incremental_starts,
        )

        events = [e for group in (triggering_asset_events or {}).values() for e in group]
        return incremental_starts(changed_from=earliest_changed_from(e.extra for e in events))

    @task(**DB_RETRY_POLICY)
    def compute_daily_candles(starts: dict) -> int:
        from pipelines.themes.jobs.compute_daily_candles import compute_daily_candles
        from pipelines.themes.jobs.incremental_starts import as_date

        return compute_daily_candles(start=as_date(starts["daily"]))

    @task(**DB_RETRY_POLICY)
    def compute_period_candles(starts: dict) -> None:
        from pipelines.themes.jobs.compute_period_candles import compute_period_candles
        from pipelines.themes.jobs.incremental_starts import as_date

        compute_period_candles(start=as_date(starts["period"]))

    @task(**DB_RETRY_POLICY)
    def compute_change_rates(starts: dict) -> int:
        from pipelines.themes.jobs.compute_change_rates import compute_change_rates
        from pipelines.themes.jobs.incremental_starts import earliest_start

        return compute_change_rates(start=earliest_start(starts))

    @task(**DB_RETRY_POLICY)
    def rank_hot_themes() -> int:
        from pipelines.themes.jobs.rank_hot_themes import rank_hot_themes

        return rank_hot_themes()

    @task(**DB_RETRY_POLICY)
    def compute_returns() -> int:
        from pipelines.themes.jobs.compute_returns import compute_returns

        return compute_returns()

    starts = resolve_starts()
    daily = compute_daily_candles(starts)
    daily >> compute_period_candles(starts) >> compute_change_rates(starts) >> rank_hot_themes()
    daily >> compute_returns()


themes_candles_compute()
