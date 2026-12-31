from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import Asset, dag, task
from airflow.sdk.exceptions import AirflowSkipException

from dags.common.retry_policies import DB_RETRY_POLICY, DEFAULT_RETRY_POLICY, LLM_RETRY_POLICY

news_clusters = Asset("etl://news/clusters")


@dag(
    dag_id="news_articles_cluster",
    start_date=datetime(2026, 1, 1),
    schedule=[Asset("etl://news/articles")],
    catchup=False,
    max_active_runs=1,
    tags=["news", "kr", "asset"],
    default_args=DEFAULT_RETRY_POLICY,
)
def news_articles_cluster():
    @task(**DB_RETRY_POLICY)
    def vectorize_articles() -> dict[str, int]:
        from pipelines.news.jobs.vectorize_articles import vectorize_articles

        return vectorize_articles()

    @task(**DB_RETRY_POLICY, trigger_rule="all_done")
    def rebuild_idf() -> dict[str, int]:
        from pipelines.news.jobs.rebuild_idf import rebuild_idf

        return rebuild_idf()

    @task(**DB_RETRY_POLICY, trigger_rule="all_done")
    def assign_clusters() -> dict[str, int]:
        from pipelines.news.jobs.assign_clusters import assign_clusters

        return assign_clusters()

    @task(**LLM_RETRY_POLICY, trigger_rule="all_done")
    def promote_clusters() -> dict[str, int]:
        from pipelines.news.jobs.promote_clusters import promote_clusters

        return promote_clusters()

    @task(**LLM_RETRY_POLICY, trigger_rule="all_done")
    def summarize_articles() -> dict[str, int]:
        from pipelines.news.jobs.summarize_articles import summarize_articles

        return summarize_articles()

    @task(
        retries=1,
        retry_delay=timedelta(minutes=5),
        trigger_rule="all_done",
        outlets=[news_clusters],
    )
    def publish_clusters() -> int:
        from pipelines.news.jobs.promote_clusters import pending_triples

        pending = pending_triples()
        if pending == 0:
            raise AirflowSkipException("삼중항 미처리 대표 0건 — 삼중항 DAG 를 깨우지 않는다")
        return pending

    @task(trigger_rule="all_done", outlets=[Asset("etl://news/summaries")])
    def publish_summaries() -> None:
        pass

    @task(trigger_rule="one_failed", retries=0)
    def fail_run_on_failure() -> None:
        raise RuntimeError("앞 task 가 실패했다 — 런을 실패로 표시한다")

    vectorize = vectorize_articles()
    rebuild = rebuild_idf()
    assign = assign_clusters()
    promote = promote_clusters()
    summarize = summarize_articles()

    vectorize >> rebuild >> assign >> promote >> [publish_clusters(), summarize]
    summarize >> publish_summaries()
    [vectorize, rebuild, assign, promote, summarize] >> fail_run_on_failure()


news_articles_cluster()
