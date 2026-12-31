"""테마 DAG 의 Asset 연결과 시작일 전달. airflow 가 없으면 skip."""

from __future__ import annotations

import os
import tempfile
from datetime import date
from pathlib import Path
from types import SimpleNamespace

import pytest

pytest.importorskip("airflow")

import pipelines.themes.jobs.incremental_starts as starts_job
import pipelines.themes.jobs.select_backfill_themes as select_job

DAGS_DIR = Path(__file__).resolve().parents[2] / "dags"
CANDLES = "etl://stocks/kr_candles_daily"


@pytest.fixture(scope="module")
def dagbag():
    os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-dagtest-"))
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS_DIR))
    assert not bag.import_errors
    return bag


def _callable(dagbag, dag_id: str, task_id: str):
    return dagbag.dags[dag_id].get_task(task_id).python_callable


def test_backfill_wakes_on_theme_master_without_params(dagbag):
    published = {o.uri for o in dagbag.dags["themes_master_sync"].get_task("load_themes").outlets}
    backfill = dagbag.dags["themes_candles_backfill"]

    assert {a.uri for a in backfill.timetable.asset_condition.objects} == published
    assert published == {"etl://themes/master"}
    assert dict(backfill.params) == {}


@pytest.mark.parametrize("run_type, expected", [("manual", True), ("asset_triggered", False)])
def test_backfill_recomputes_all_only_on_manual_run(dagbag, monkeypatch, run_type, expected):
    from airflow.sdk.api.datamodels._generated import DagRunType

    asked = []
    monkeypatch.setattr(
        select_job, "select_backfill_themes", lambda all_themes: asked.append(all_themes) or [1]
    )
    select = _callable(dagbag, "themes_candles_backfill", "select_backfill_themes")

    select(dag_run=SimpleNamespace(run_type=DagRunType(run_type)))

    assert asked == [expected]


def test_backfill_skips_without_targets(dagbag, monkeypatch):
    from airflow.sdk.exceptions import AirflowSkipException

    monkeypatch.setattr(select_job, "select_backfill_themes", lambda all_themes: [])
    select = _callable(dagbag, "themes_candles_backfill", "select_backfill_themes")

    with pytest.raises(AirflowSkipException):
        select(dag_run=SimpleNamespace(run_type="asset_triggered"))


def _published_extra(dagbag, dag_id: str, **kwargs) -> dict:
    from airflow.sdk import Asset
    from airflow.sdk.execution_time.context import OutletEventAccessors

    events = OutletEventAccessors()
    _callable(dagbag, dag_id, "publish_candles_daily")(outlet_events=events, **kwargs)
    return events[Asset(CANDLES)].extra


def test_stock_backfills_publish_where_candles_changed(dagbag):
    daily = _published_extra(dagbag, "stocks_kr_candles_daily_refresh", start="2025-03-04")
    refetched = _published_extra(
        dagbag, "stocks_kr_history_backfill", computed=1, params={"refetch_tickers": ["005930"]}
    )
    filled = _published_extra(
        dagbag, "stocks_kr_history_backfill", computed=1, params={"refetch_tickers": []}
    )

    assert starts_job.earliest_changed_from([daily]) == date(2025, 3, 4)
    assert starts_job.earliest_changed_from([refetched]) is not None
    assert starts_job.earliest_changed_from([filled]) is None


def test_compute_starts_from_the_earliest_triggering_event(dagbag, monkeypatch):
    from airflow.sdk.definitions.asset import AssetUniqueKey
    from airflow.sdk.execution_time.context import TriggeringAssetEventsAccessor

    asked = []
    monkeypatch.setattr(
        starts_job, "incremental_starts", lambda changed_from: asked.append(changed_from) or {}
    )
    resolve = _callable(dagbag, "themes_candles_compute", "resolve_starts")
    extras = [{}, {"changed_from": "2026-11-24"}, {"changed_from": "2025-03-04"}]
    key = AssetUniqueKey(name=CANDLES, uri=CANDLES)

    resolve(
        triggering_asset_events=TriggeringAssetEventsAccessor(
            {key: [SimpleNamespace(extra=extra) for extra in extras]}
        )
    )
    resolve(triggering_asset_events=TriggeringAssetEventsAccessor({}))

    assert asked == [date(2025, 3, 4), None]
