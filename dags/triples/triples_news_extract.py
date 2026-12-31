from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, dag, task

from dags.common.retry_policies import DEFAULT_RETRY_POLICY, LLM_RETRY_POLICY


@dag(
    dag_id="triples_news_extract",
    start_date=datetime(2026, 1, 1),
    schedule=[Asset("etl://news/clusters")],
    catchup=False,
    max_active_runs=1,
    tags=["triples", "kr", "asset"],
    default_args=DEFAULT_RETRY_POLICY,
)
def triples_news_extract():
    @task(**LLM_RETRY_POLICY)
    def filter_news_entities() -> dict[str, int]:
        from pipelines.triples.jobs.filter_news_entities import filter_news_entities

        return filter_news_entities()

    @task(**LLM_RETRY_POLICY, trigger_rule="all_done")
    def extract_news_candidates() -> dict[str, int]:
        from pipelines.triples.jobs.extract_news_candidates import extract_news_candidates

        return extract_news_candidates()

    @task(**LLM_RETRY_POLICY, trigger_rule="all_done")
    def evaluate_news_triples() -> dict[str, int]:
        from pipelines.triples.jobs.evaluate_news_triples import evaluate_news_triples

        return evaluate_news_triples()

    @task(trigger_rule="all_done", outlets=[Asset("etl://triples/news")])
    def publish_triples() -> None:
        pass

    @task(trigger_rule="one_failed", retries=0)
    def fail_run_on_failure() -> None:
        raise RuntimeError("앞 task 가 실패했다 — 런을 실패로 표시한다")

    filter_entities = filter_news_entities()
    extract_candidates = extract_news_candidates()
    evaluate_triples = evaluate_news_triples()

    filter_entities >> extract_candidates >> evaluate_triples >> publish_triples()
    [filter_entities, extract_candidates, evaluate_triples] >> fail_run_on_failure()


triples_news_extract()
