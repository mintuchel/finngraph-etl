from __future__ import annotations

from datetime import datetime

from airflow.sdk import dag, task


@dag(
    dag_id="health_check",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["health"],
)
def health_check():
    @task
    def ping() -> str:
        return "ok"

    ping()


health_check()
