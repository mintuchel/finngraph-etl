from __future__ import annotations

from datetime import datetime

from airflow.sdk import Asset, Param, dag, task

from dags.common.retry_policies import DB_RETRY_POLICY, DEFAULT_RETRY_POLICY


@dag(
    dag_id="graph_sync",
    start_date=datetime(2026, 1, 1),
    schedule=Asset("etl://news/summaries") | Asset("etl://triples/news"),
    catchup=False,
    max_active_runs=1,
    tags=["graph", "kr", "asset"],
    params={
        "rebuild": Param(
            False,
            type="boolean",
            description="Neo4j 를 비우고 news_triples.synced_at 을 전부 되돌린 뒤 다시 만든다",
        )
    },
    default_args=DEFAULT_RETRY_POLICY,
)
def graph_sync():
    @task(**DB_RETRY_POLICY)
    def sync_nodes(params: dict) -> dict[str, int]:
        from pipelines.graph.jobs.sync_nodes import sync_nodes

        return sync_nodes(rebuild=params["rebuild"])

    @task(**DB_RETRY_POLICY)
    def link_event_stocks() -> dict[str, int]:
        from pipelines.graph.jobs.link_event_stocks import link_event_stocks

        return link_event_stocks()

    @task(**DB_RETRY_POLICY)
    def link_stock_relations() -> dict[str, int]:
        from pipelines.graph.jobs.link_stock_relations import link_stock_relations

        return link_stock_relations()

    sync_nodes() >> link_event_stocks() >> link_stock_relations()


graph_sync()
