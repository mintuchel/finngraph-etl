from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, dag, task

from dags.common.retry_policies import (
    CRAWLING_RETRY_POLICY,
    DB_RETRY_POLICY,
    DEFAULT_RETRY_POLICY,
)

themes_master = Asset("etl://themes/master")


@dag(
    dag_id="themes_master_sync",
    start_date=datetime(2026, 1, 1),
    schedule="0 23 * * 0",
    catchup=False,
    max_active_runs=1,
    tags=["themes", "kr", "weekly"],
    default_args=DEFAULT_RETRY_POLICY,
)
def themes_master_sync():
    @task(**CRAWLING_RETRY_POLICY)
    def list_judal_chunks() -> list[str]:
        from pipelines.themes.jobs.extract_judal_themes import list_chunks

        return list_chunks()

    @task(**CRAWLING_RETRY_POLICY, max_active_tis_per_dag=1)
    def extract_judal_themes(chunk_path: str) -> str:
        from pipelines.themes.jobs.extract_judal_themes import extract_judal_themes

        return extract_judal_themes(chunk_path)

    @task(**CRAWLING_RETRY_POLICY)
    def list_naver_chunks() -> list[str]:
        from pipelines.themes.jobs.extract_naver_themes import list_chunks

        return list_chunks()

    @task(**CRAWLING_RETRY_POLICY, max_active_tis_per_dag=1)
    def extract_naver_themes(chunk_path: str) -> str:
        from pipelines.themes.jobs.extract_naver_themes import extract_naver_themes

        return extract_naver_themes(chunk_path)

    @task(**DB_RETRY_POLICY)
    def merge_themes(judal_paths: list[str], naver_paths: list[str]) -> str:
        from pipelines.themes.jobs.merge_themes import merge_themes

        return merge_themes(list(judal_paths) + list(naver_paths))

    @task(**DB_RETRY_POLICY, outlets=[themes_master])
    def load_themes(merged_path: str) -> int:
        from pipelines.themes.jobs.load_themes import load_themes

        return load_themes(merged_path)

    judal = extract_judal_themes.expand(chunk_path=list_judal_chunks())
    naver = extract_naver_themes.expand(chunk_path=list_naver_chunks())
    load_themes(merge_themes(judal_paths=judal, naver_paths=naver))


themes_master_sync()
