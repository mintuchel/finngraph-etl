"""리서치 DAG 의 Asset 연결과 task 배선. airflow 가 없으면 skip."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("airflow")

import pipelines.researches.jobs.select_backfill_tickers as select_job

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


def _wakes_on(dag) -> set[str]:
    return {asset.uri for asset in dag.timetable.asset_condition.objects}


def test_backfill_wakes_on_stock_master_without_params(dagbag):
    master = dagbag.dags["stocks_kr_master_sync"].get_task("sync_master")
    backfill = dagbag.dags["researches_reports_backfill"]

    assert _wakes_on(backfill) == {outlet.uri for outlet in master.outlets}
    assert dict(backfill.params) == {}


def test_collect_has_no_params(dagbag):
    assert dict(dagbag.dags["researches_reports_collect"].params) == {}


@pytest.mark.parametrize("run_type, expected", [("manual", True), ("asset_triggered", False)])
def test_backfill_reads_every_ticker_only_on_manual_run(dagbag, monkeypatch, run_type, expected):
    from airflow.sdk.api.datamodels._generated import DagRunType

    asked = []
    monkeypatch.setattr(
        select_job,
        "select_backfill_tickers",
        lambda all_tickers: asked.append(all_tickers) or [["005930"]],
    )
    select = dagbag.dags["researches_reports_backfill"].get_task("select_backfill_tickers")

    select.python_callable(dag_run=SimpleNamespace(run_type=DagRunType(run_type)))

    assert asked == [expected]


@pytest.mark.parametrize(
    "dag_id, leaf",
    [
        ("researches_reports_backfill", "backfill_reports"),
        ("researches_reports_collect", "collect_reports"),
    ],
)
def test_work_task_is_the_only_leaf(dagbag, dag_id, leaf):
    dag = dagbag.dags[dag_id]

    assert [task.task_id for task in dag.leaves] == [leaf]
    assert dag.get_task(leaf).trigger_rule.value == "all_success"
