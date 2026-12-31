"""graph_sync 와 그것을 깨우는 Asset 배선. airflow 가 설치돼 있어야 한다(없으면 skip).

scripts/validate_dags.py 와 같은 방식으로 dags/ 를 DagBag 에 실제로 올려 본다.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAGS_DIR = Path(__file__).resolve().parents[2] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-dagtest-"))
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS_DIR))
    assert not bag.import_errors
    return bag


def _outlet_uris(bag, dag_id: str, task_id: str) -> set[str]:
    return {outlet.uri for outlet in bag.dags[dag_id].get_task(task_id).outlets}


def test_graph_dag_runs_three_tasks_in_order(dagbag):
    dag = dagbag.dags.get("graph_sync")
    assert dag is not None
    assert dag.max_active_runs == 1
    assert set(dag.task_ids) == {"sync_nodes", "link_event_stocks", "link_stock_relations"}
    assert dag.get_task("sync_nodes").downstream_task_ids == {"link_event_stocks"}
    assert dag.get_task("link_event_stocks").downstream_task_ids == {"link_stock_relations"}
    assert dag.params["rebuild"] is False
    assert set(dag.tags) == {"graph", "kr", "asset"}


def test_graph_dag_wakes_on_either_asset(dagbag):
    condition = dagbag.dags["graph_sync"].timetable.asset_condition
    assert {asset.uri for asset in condition.objects} == {
        "etl://news/summaries",
        "etl://triples/news",
    }
    assert type(condition).__name__ == "AssetAny"


@pytest.mark.parametrize(
    "dag_id, task_id, uri",
    [
        ("news_articles_cluster", "publish_summaries", "etl://news/summaries"),
        ("triples_news_extract", "publish_triples", "etl://triples/news"),
    ],
)
def test_upstream_tasks_publish_the_assets(dagbag, dag_id, task_id, uri):
    assert uri in _outlet_uris(dagbag, dag_id, task_id)


def test_publish_clusters_publishes_only_the_clusters_asset(dagbag):
    assert _outlet_uris(dagbag, "news_articles_cluster", "publish_clusters") == {
        "etl://news/clusters"
    }
