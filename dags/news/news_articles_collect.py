from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import Asset, dag, task, task_group
from airflow.sdk.exceptions import AirflowSkipException

from dags.common.retry_policies import (
    API_RETRY_POLICY,
    CRAWLING_RETRY_POLICY,
    DB_RETRY_POLICY,
    DEFAULT_RETRY_POLICY,
    LLM_RETRY_POLICY,
)

JUDGE_PARALLEL_CHUNKS = 2
CRAWL_PARALLEL_CHUNKS = 2
COLLECT_LOOKBACK_DAYS = 30


news_articles = Asset("etl://news/articles")


@dag(
    dag_id="news_articles_collect",
    start_date=datetime(2026, 1, 1),
    schedule="0 9,12,15,18 * * *",
    catchup=False,
    max_active_runs=1,
    tags=["news", "daily"],
    default_args=DEFAULT_RETRY_POLICY,
)
def news_articles_collect():
    @task(**DB_RETRY_POLICY)
    def select_stocks() -> list[list[int]]:
        from pipelines.news.jobs.select_stocks import select_stocks

        chunks = select_stocks()
        if not chunks:
            raise AirflowSkipException("검색할 종목이 없다")
        return chunks

    @task(**API_RETRY_POLICY, max_active_tis_per_dag=1)
    def search_articles(stock_ids: list[int]) -> dict:
        from pipelines.news.jobs.search_articles import search_articles

        return search_articles(stock_ids, lookback_days=COLLECT_LOOKBACK_DAYS)

    @task(**DB_RETRY_POLICY, trigger_rule="all_done")
    def dedupe_articles() -> list[list[int]]:
        from pipelines.news.jobs.dedupe_articles import dedupe_articles

        chunks = dedupe_articles()
        if not chunks:
            raise AirflowSkipException("판정·본문이 남은 기사가 없다")
        return chunks

    @task(**LLM_RETRY_POLICY, max_active_tis_per_dag=JUDGE_PARALLEL_CHUNKS)
    def judge_articles(candidate_ids: list[int], ti=None) -> dict[str, int]:
        from pipelines.news.jobs.judge_articles import judge_articles

        return judge_articles(candidate_ids, final_attempt=ti.try_number > ti.max_tries)

    @task(
        **{**CRAWLING_RETRY_POLICY, "retry_delay": timedelta(minutes=5)},
        max_active_tis_per_dag=CRAWL_PARALLEL_CHUNKS,
    )
    def crawl_articles(candidate_ids: list[int]) -> dict[str, int]:
        from pipelines.news.jobs.crawl_articles import crawl_articles

        return crawl_articles(candidate_ids)

    @task_group
    def process_chunk(candidate_ids: list[int]):
        crawled = crawl_articles(candidate_ids)
        judge_articles(candidate_ids) >> crawled
        return crawled

    @task(trigger_rule="all_done", outlets=[news_articles])
    def publish_articles(
        results: list[dict[str, int] | None] | dict[str, int] | None,
    ) -> dict[str, int]:
        if results is None:
            results = []
        elif isinstance(results, dict):
            results = [results]
        total = {"saved": 0, "linked": 0, "chunks": 0}
        for result in results:
            if result is None:
                continue
            total["saved"] += result["saved"]
            total["linked"] += result["linked"]
            total["chunks"] += 1
        if total["saved"] == 0:
            raise AirflowSkipException(f"신규 저장 0건 (청크 {total['chunks']}개)")
        return total

    chunks = dedupe_articles()
    search_articles.expand(stock_ids=select_stocks()) >> chunks
    publish_articles(process_chunk.expand(candidate_ids=chunks))


news_articles_collect()
