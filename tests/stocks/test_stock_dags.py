"""종목 DAG 의 Asset 연결과 백필 task 순서. airflow 가 없으면 skip."""

from __future__ import annotations

import os
import tempfile
from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAGS_DIR = Path(__file__).resolve().parents[2] / "dags"
MASTER = "etl://stocks/kr_master"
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


@pytest.mark.parametrize(
    "dag_id, uris",
    [
        ("stocks_kr_history_backfill", {MASTER}),
        ("stocks_us_history_backfill", {"etl://stocks/us_master"}),
        ("stocks_kr_candles_compute", {CANDLES}),
        ("stocks_aliases_sync", {MASTER, "etl://stocks/us_master"}),
    ],
)
def test_dag_wakes_on_assets(dagbag, dag_id, uris):
    condition = dagbag.dags[dag_id].timetable.asset_condition
    assert {asset.uri for asset in condition.objects} == uris


def test_aliases_wake_on_either_master(dagbag):
    condition = dagbag.dags["stocks_aliases_sync"].timetable.asset_condition
    assert type(condition).__name__ == "AssetAny"


def test_history_backfill_only_param_is_refetch_tickers(dagbag):
    assert dict(dagbag.dags["stocks_kr_history_backfill"].params) == {"refetch_tickers": []}


def test_history_backfill_order(dagbag):
    dag = dagbag.dags["stocks_kr_history_backfill"]
    upstream = {t.task_id: t.upstream_task_ids for t in dag.tasks}

    assert "backfill_daily_candles" in upstream["compute_period_candles"]
    assert upstream["publish_candles_daily"] == {"compute_period_candles"}
    assert "backfill_daily_candles" in upstream["select_valuation_tickers"]
    assert upstream["collect_annual_valuations"] == {"select_valuation_tickers"}
    assert [o.uri for o in dag.get_task("publish_candles_daily").outlets] == [CANDLES]
    for task_id in ("compute_period_candles", "select_valuation_tickers"):
        assert dag.get_task(task_id).trigger_rule == "none_failed"


def test_candles_compute_tasks_are_independent(dagbag):
    dag = dagbag.dags["stocks_kr_candles_compute"]
    assert {t.task_id for t in dag.tasks} == {"compute_period_candles", "compute_returns"}
    assert all(not t.upstream_task_ids for t in dag.tasks)


def test_daily_refresh_computes_period_candles_before_publishing(dagbag):
    dag = dagbag.dags["stocks_kr_candles_daily_refresh"]
    upstream = {t.task_id: t.upstream_task_ids for t in dag.tasks}

    assert dict(dag.params) == {"start_date": None}
    assert upstream["backfill_daily_candles"] == {"resolve_start", "make_ticker_chunks"}
    assert upstream["compute_period_candles"] == {"resolve_start", "backfill_daily_candles"}
    assert upstream["publish_candles_daily"] == {"resolve_start", "compute_period_candles"}
    assert [o.uri for o in dag.get_task("publish_candles_daily").outlets] == [CANDLES]


US_CANDLES = "etl://stocks/us_candles_daily"


def test_us_candles_do_not_wake_domestic_dags(dagbag):
    woken = {
        dag_id
        for dag_id, dag in dagbag.dags.items()
        if getattr(dag.timetable, "asset_condition", None)
        and US_CANDLES in {a.uri for a in dag.timetable.asset_condition.objects}
    }
    assert woken == {"stocks_us_candles_compute"}


def test_us_dags_publish_us_candles(dagbag):
    for dag_id in (
        "stocks_us_quotes_collect",
        "stocks_us_candles_daily_refresh",
        "stocks_us_history_backfill",
    ):
        outlets = dagbag.dags[dag_id].get_task("publish_candles_daily").outlets
        assert [o.uri for o in outlets] == [US_CANDLES]


def test_us_refresh_order(dagbag):
    dag = dagbag.dags["stocks_us_candles_daily_refresh"]
    upstream = {t.task_id: t.upstream_task_ids for t in dag.tasks}
    assert upstream["compute_period_candles"] == {"resolve_start", "refresh_daily_candles"}
    assert upstream["publish_candles_daily"] == {"compute_period_candles"}


def test_us_history_backfill_order(dagbag):
    dag = dagbag.dags["stocks_us_history_backfill"]
    upstream = {t.task_id: t.upstream_task_ids for t in dag.tasks}
    assert dict(dag.params) == {"refetch_tickers": []}
    assert upstream["compute_period_candles"] == {"backfill_daily_candles"}
    assert upstream["publish_candles_daily"] == {"compute_period_candles"}


def test_us_quotes_run_from_23_to_06_kst(dagbag):
    """월요일 23:00 부터 화요일 06:00 까지 30분 간격이고, 토요일 06:00 뒤에는 돌지 않는다."""
    from datetime import datetime
    from zoneinfo import ZoneInfo

    from croniter import croniter

    from dags.stocks.stocks_us_quotes_collect import CLOSE_CRON, EVENING_CRON, NIGHT_CRON

    kst = ZoneInfo("Asia/Seoul")
    start, end = datetime(2027, 1, 3, 12, tzinfo=kst), datetime(2027, 1, 10, 12, tzinfo=kst)
    runs = set()
    for cron in (EVENING_CRON, NIGHT_CRON, CLOSE_CRON):
        it = croniter(cron, start)
        while (at := it.get_next(datetime)) < end:
            runs.add(at.replace(tzinfo=None))

    assert len(runs) == 5 * 15
    assert min(runs) == datetime(2027, 1, 4, 23, 0)
    assert max(runs) == datetime(2027, 1, 9, 6, 0)
