"""종목 → 회사 → 재무 DAG 가 Asset 으로 이어지는지. airflow 가 없으면 skip."""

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


@pytest.mark.parametrize(
    "upstream, task_id, downstream",
    [
        ("stocks_kr_master_sync", "sync_master", "companies_kr_master_sync"),
        ("companies_kr_master_sync", "sync_corp_codes", "companies_kr_fundamentals_backfill"),
    ],
)
def test_dag_wakes_on_upstream_asset(dagbag, upstream, task_id, downstream):
    published = {o.uri for o in dagbag.dags[upstream].get_task(task_id).outlets}
    condition = dagbag.dags[downstream].timetable.asset_condition
    assert {asset.uri for asset in condition.objects} == published


def test_fundamentals_backfill_refetches_all_only_when_asked(dagbag):
    params = dagbag.dags["companies_kr_fundamentals_backfill"].params
    assert dict(params) == {"refetch_all": False}
