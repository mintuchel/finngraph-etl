from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, dag, task
from airflow.sdk.exceptions import AirflowSkipException

from dags.common.retry_policies import DB_RETRY_POLICY, DEFAULT_RETRY_POLICY


@dag(
    dag_id="themes_candles_backfill",
    description=(
        "자동 실행은 과거 봉이 부족한 테마만, 수동 실행은 전 테마의 봉을 처음부터 다시 계산한다"
    ),
    start_date=datetime(2026, 1, 1),
    schedule=[Asset("etl://themes/master")],
    catchup=False,
    max_active_runs=1,
    tags=["themes", "kr", "asset", "backfill"],
    default_args=DEFAULT_RETRY_POLICY,
)
def themes_candles_backfill():
    @task(**DB_RETRY_POLICY)
    def select_backfill_themes(dag_run=None) -> list[int]:
        from pipelines.themes.jobs.select_backfill_themes import select_backfill_themes

        theme_ids = select_backfill_themes(all_themes=dag_run.run_type == "manual")
        if not theme_ids:
            raise AirflowSkipException("과거 봉을 채울 테마가 없다")
        return theme_ids

    @task(**DB_RETRY_POLICY)
    def compute_daily_candles(theme_ids: list[int]) -> int:
        from pipelines.themes.jobs.compute_daily_candles import compute_daily_candles

        return compute_daily_candles(theme_ids=theme_ids)

    @task(**DB_RETRY_POLICY)
    def compute_period_candles(theme_ids: list[int]) -> None:
        from pipelines.themes.jobs.compute_period_candles import compute_period_candles

        compute_period_candles(theme_ids=theme_ids)

    @task(**DB_RETRY_POLICY)
    def compute_change_rates(theme_ids: list[int]) -> int:
        from pipelines.themes.jobs.compute_change_rates import compute_change_rates

        return compute_change_rates(theme_ids=theme_ids)

    @task(**DB_RETRY_POLICY)
    def rank_hot_themes() -> int:
        from pipelines.themes.jobs.rank_hot_themes import rank_hot_themes

        return rank_hot_themes()

    @task(**DB_RETRY_POLICY)
    def compute_returns(theme_ids: list[int]) -> int:
        from pipelines.themes.jobs.compute_returns import compute_returns

        return compute_returns(theme_ids=theme_ids)

    themes = select_backfill_themes()
    daily = compute_daily_candles(themes)
    daily >> compute_period_candles(themes) >> compute_change_rates(themes) >> rank_hot_themes()
    daily >> compute_returns(themes)


themes_candles_backfill()
