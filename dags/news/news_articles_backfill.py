from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import Asset, Param, dag, task, task_group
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
BACKFILL_MAX_PAGES = 10


news_articles = Asset("etl://news/articles")


@dag(
    dag_id="news_articles_backfill",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["news", "kr", "backfill"],
    params={
        "lookback_days": Param(
            default=200,
            type="integer",
            minimum=1,
            maximum=365,
            title="수집 기간(일)",
            description=(
                "트리거 시각에서 거슬러 읽을 일수. 네이버가 검색어당 최신 1,000건까지만 주므로 "
                "기사가 많은 종목은 이 기간을 다 읽지 못할 수 있다"
            ),
        ),
    },
    default_args=DEFAULT_RETRY_POLICY,
)
def news_articles_backfill():
    @task(**DB_RETRY_POLICY)
    def select_backfill_stocks() -> list[list[int]]:
        from pipelines.news.jobs.select_backfill_stocks import select_backfill_stocks

        chunks = select_backfill_stocks()
        if not chunks:
            raise AirflowSkipException("검색할 종목이 없다")
        return chunks

    @task(**API_RETRY_POLICY, max_active_tis_per_dag=1)
    def search_articles(stock_ids: list[int], params: dict) -> dict:
        from pipelines.news.jobs.search_articles import search_articles

        return search_articles(
            stock_ids,
            lookback_days=params["lookback_days"],
            max_pages=BACKFILL_MAX_PAGES,
        )

    @task(**DB_RETRY_POLICY, trigger_rule="none_failed")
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

    @task(trigger_rule="none_failed", outlets=[news_articles])
    def publish_articles(results: list[dict[str, int]]) -> dict[str, int]:
        total = {"saved": 0, "linked": 0, "chunks": 0}
        for result in results:
            total["saved"] += result["saved"]
            total["linked"] += result["linked"]
            total["chunks"] += 1
        if total["saved"] == 0:
            raise AirflowSkipException(f"신규 저장 0건 (청크 {total['chunks']}개)")
        return total

    chunks = dedupe_articles()
    search_articles.expand(stock_ids=select_backfill_stocks()) >> chunks
    publish_articles(process_chunk.expand(candidate_ids=chunks))


news_articles_backfill()
