"""뉴스 클러스터 DAG 의 실패 처리 배선. airflow 가 설치돼 있어야 한다(없으면 skip).

작업 task 가 실패율 초과로 FAILED 여도 뒤 task 와 Asset 발행은 돌고, 감시 task 가 런을 실패로 만든다.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAGS_DIR = Path(__file__).resolve().parents[2] / "dags" / "news"
WORK = {
    "vectorize_articles",
    "rebuild_idf",
    "assign_clusters",
    "promote_clusters",
    "summarize_articles",
}
WATCH = "fail_run_on_failure"


@pytest.fixture(scope="module")
def dagbag():
    os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-dagtest-"))
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS_DIR))
    assert not bag.import_errors
    return bag


def _rule(dag, task_id):
    return dag.get_task(task_id).trigger_rule.value


def _outlets(dag, task_id):
    return {outlet.uri for outlet in dag.get_task(task_id).outlets}


def test_cluster_dag_runs_later_tasks_after_failures(dagbag):
    dag = dagbag.dags["news_articles_cluster"]

    assert set(dag.task_ids) == WORK | {"publish_clusters", "publish_summaries", WATCH}
    assert _rule(dag, "vectorize_articles") == "all_success"
    for task_id in ("rebuild_idf", "assign_clusters", "promote_clusters", "summarize_articles"):
        assert _rule(dag, task_id) == "all_done"
    assert dag.get_task("vectorize_articles").downstream_task_ids == {"rebuild_idf", WATCH}
    assert dag.get_task("rebuild_idf").downstream_task_ids == {"assign_clusters", WATCH}
    assert dag.get_task("assign_clusters").downstream_task_ids == {"promote_clusters", WATCH}
    assert dag.get_task("promote_clusters").downstream_task_ids == {
        "publish_clusters",
        "summarize_articles",
        WATCH,
    }
    assert dag.get_task("summarize_articles").downstream_task_ids == {"publish_summaries", WATCH}


def test_cluster_dag_publishes_after_failures(dagbag):
    dag = dagbag.dags["news_articles_cluster"]

    for task_id in WORK:
        assert not dag.get_task(task_id).outlets
    assert _rule(dag, "publish_clusters") == "all_done"
    assert _outlets(dag, "publish_clusters") == {"etl://news/clusters"}
    assert dag.get_task("publish_clusters").retries == 1
    assert _rule(dag, "publish_summaries") == "all_done"
    assert _outlets(dag, "publish_summaries") == {"etl://news/summaries"}


def test_watcher_fails_the_run_when_a_work_task_failed(dagbag):
    watcher = dagbag.dags["news_articles_cluster"].get_task(WATCH)

    assert watcher.trigger_rule.value == "one_failed"
    assert watcher.upstream_task_ids == WORK
    assert watcher.retries == 0


def test_cluster_steps_run_only_in_the_cluster_dag(dagbag):
    assert "news_idf_rebuild" not in dagbag.dags
    for dag_id, dag in dagbag.dags.items():
        if dag_id != "news_articles_cluster":
            assert not WORK & set(dag.task_ids)


def test_publish_clusters_skips_when_no_representative_is_pending(dagbag, monkeypatch):
    from airflow.sdk.exceptions import AirflowSkipException

    import pipelines.news.jobs.promote_clusters as promote_job

    publish = dagbag.dags["news_articles_cluster"].get_task("publish_clusters").python_callable

    monkeypatch.setattr(promote_job, "pending_triples", lambda: 2)
    assert publish() == 2
    monkeypatch.setattr(promote_job, "pending_triples", lambda: 0)
    with pytest.raises(AirflowSkipException):
        publish()


def test_watcher_raises(dagbag):
    with pytest.raises(RuntimeError):
        dagbag.dags["news_articles_cluster"].get_task(WATCH).python_callable()
