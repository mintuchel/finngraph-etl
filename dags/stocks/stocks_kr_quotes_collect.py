from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import Asset, dag, task
from airflow.timetables.trigger import MultipleCronTriggerTimetable

from dags.common.retry_policies import DEFAULT_RETRY_POLICY

INTRADAY_CRON = "*/30 9-15 * * 1-5"
CLOSE_CRON = "0 18 * * 1-5"
TIMEZONE = "Asia/Seoul"

stocks_candles_daily = Asset("etl://stocks/kr_candles_daily")


@dag(
    dag_id="stocks_kr_quotes_collect",
    start_date=datetime(2026, 1, 1),
    schedule=MultipleCronTriggerTimetable(INTRADAY_CRON, CLOSE_CRON, timezone=TIMEZONE),
    catchup=False,
    max_active_runs=1,
    tags=["stocks", "kr", "daily"],
    default_args=DEFAULT_RETRY_POLICY,
)
def stocks_kr_quotes_collect():
    @task(retries=2, retry_delay=timedelta(minutes=2))
    def collect_quotes() -> int:
        from pipelines.stocks.jobs.collect_quotes import collect_quotes

        return collect_quotes()

    @task(outlets=[stocks_candles_daily])
    def publish_candles_daily(loaded: int) -> int:
        return loaded

    publish_candles_daily(collect_quotes())


stocks_kr_quotes_collect()
