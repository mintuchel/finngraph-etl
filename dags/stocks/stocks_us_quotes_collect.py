from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import Asset, dag, task
from airflow.timetables.trigger import MultipleCronTriggerTimetable

from dags.common.retry_policies import DEFAULT_RETRY_POLICY

EVENING_CRON = "0,30 23 * * 1-5"
NIGHT_CRON = "*/30 0-5 * * 2-6"
CLOSE_CRON = "0 6 * * 2-6"
TIMEZONE = "Asia/Seoul"

stocks_us_candles_daily = Asset("etl://stocks/us_candles_daily")


@dag(
    dag_id="stocks_us_quotes_collect",
    start_date=datetime(2026, 1, 1),
    schedule=MultipleCronTriggerTimetable(EVENING_CRON, NIGHT_CRON, CLOSE_CRON, timezone=TIMEZONE),
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "us", "daily"],
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_us_quotes_collect():
    @task(retries=2, retry_delay=timedelta(minutes=2))
    def collect_us_quotes() -> int:
        from pipelines.stocks.jobs.us_daily_candles import collect_us_quotes

        return collect_us_quotes()

    @task(outlets=[stocks_us_candles_daily])
    def publish_candles_daily(loaded: int) -> int:
        return loaded

    publish_candles_daily(collect_us_quotes())


stocks_us_quotes_collect()
