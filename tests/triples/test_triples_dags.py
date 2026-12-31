"""뉴스 삼중항 추출 DAG 의 단계 순서와 실패 처리 배선. airflow 가 설치돼 있어야 한다(없으면 skip).

추출은 외부 호출 단위로 task 3개다. 앞 task 가 실패율 초과로 FAILED 여도 뒤 task 와 Asset 발행은
돌고, 감시 task 가 런을 실패로 만든다.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAGS_DIR = Path(__file__).resolve().parents[2] / "dags" / "triples"
DAG_ID = "triples_news_extract"
WATCH = "fail_run_on_failure"
STAGES = ["filter_news_entities", "extract_news_candidates", "evaluate_news_triples"]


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


def test_dag_wakes_on_news_clusters(dagbag):
    condition = dagbag.dags[DAG_ID].timetable.asset_condition

    assert {asset.uri for asset in condition.objects} == {"etl://news/clusters"}


def test_stages_run_in_call_order_and_continue_after_failures(dagbag):
    dag = dagbag.dags[DAG_ID]

    assert set(dag.task_ids) == {*STAGES, "publish_triples", WATCH}
    assert dag.get_task(STAGES[0]).upstream_task_ids == set()
    assert dag.get_task(STAGES[1]).upstream_task_ids == {STAGES[0]}
    assert dag.get_task(STAGES[2]).upstream_task_ids == {STAGES[1]}
    assert _rule(dag, STAGES[1]) == "all_done" and _rule(dag, STAGES[2]) == "all_done"


def test_dag_publishes_after_failures(dagbag):
    dag = dagbag.dags[DAG_ID]

    assert not any(dag.get_task(stage).outlets for stage in STAGES)
    assert dag.get_task("publish_triples").upstream_task_ids == {STAGES[2]}
    assert _rule(dag, "publish_triples") == "all_done"
    assert _outlets(dag, "publish_triples") == {"etl://triples/news"}


def test_watcher_fails_the_run_when_any_stage_failed(dagbag):
    watcher = dagbag.dags[DAG_ID].get_task(WATCH)

    assert watcher.trigger_rule.value == "one_failed"
    assert watcher.upstream_task_ids == set(STAGES)
    assert watcher.retries == 0
    with pytest.raises(RuntimeError):
        watcher.python_callable()
