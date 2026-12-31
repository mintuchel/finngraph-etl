"""테마 봉 증분 시작점. DB 테스트는 2099년 날짜를 써서 실데이터보다 항상 최신이 되게 한다."""

from __future__ import annotations

import os
import tempfile
from datetime import date
from pathlib import Path

import pytest

import pipelines.themes.jobs.incremental_starts as starts_job
from pipelines.themes.repositories import theme_candles_daily, theme_candles_period

DAGS_DIR = Path(__file__).resolve().parents[2] / "dags" / "themes"


class _DummyConn:
    def __enter__(self):
        return None

    def __exit__(self, *exc_info):
        return False


def _theme(conn) -> int:
    return conn.execute("INSERT INTO themes (name) VALUES ('증분테스트') RETURNING id").fetchone()[
        0
    ]


def test_select_latest_trade_date(db_conn):
    theme_id = _theme(db_conn)
    db_conn.execute(
        "INSERT INTO theme_candles_daily (theme_id, trade_date, close)"
        " VALUES (%s, '2099-12-23', 1), (%s, '2099-12-24', 1)",
        (theme_id, theme_id),
    )

    assert theme_candles_daily.select_latest_trade_date(db_conn) == date(2099, 12, 24)


def test_select_latest_base_dates(db_conn):
    theme_id = _theme(db_conn)
    db_conn.execute(
        "INSERT INTO theme_candles_period (theme_id, period, base_date, close)"
        " VALUES (%s, 'W', '2099-12-14', 1), (%s, 'W', '2099-12-21', 1), (%s, 'M', '2099-12-01', 1)",
        (theme_id, theme_id, theme_id),
    )

    assert theme_candles_period.select_latest_base_dates(db_conn) == {
        "W": date(2099, 12, 21),
        "M": date(2099, 12, 1),
    }


@pytest.mark.parametrize(
    "daily, period, expected",
    [
        (
            date(2026, 12, 10),
            {"W": date(2026, 12, 7), "M": date(2026, 12, 1)},
            {"daily": "2026-11-30", "period": "2026-11-21"},
        ),
        (
            date(2026, 12, 23),
            {"W": date(2026, 12, 21), "M": date(2026, 12, 21)},
            {"daily": "2026-12-13", "period": "2026-12-11"},
        ),
        (None, {}, {"daily": None, "period": None}),
    ],
)
def test_starts(monkeypatch, daily, period, expected):
    monkeypatch.setattr(starts_job, "connection", lambda: _DummyConn())
    monkeypatch.setattr(starts_job, "select_latest_trade_date", lambda conn: daily)
    monkeypatch.setattr(starts_job, "select_latest_base_dates", lambda conn: period)

    assert starts_job.incremental_starts() == expected


@pytest.mark.parametrize(
    "changed_from, expected",
    [
        (date(2026, 11, 24), {"daily": "2026-11-14", "period": "2026-11-14"}),
        (date(2026, 12, 23), {"daily": "2026-12-13", "period": "2026-12-11"}),
    ],
)
def test_starts_reach_back_to_changed_stock_candles(monkeypatch, changed_from, expected):
    monkeypatch.setattr(starts_job, "connection", lambda: _DummyConn())
    monkeypatch.setattr(starts_job, "select_latest_trade_date", lambda conn: date(2026, 12, 23))
    monkeypatch.setattr(
        starts_job,
        "select_latest_base_dates",
        lambda conn: {"W": date(2026, 12, 21), "M": date(2026, 12, 21)},
    )

    assert starts_job.incremental_starts(changed_from) == expected


def test_starts_stay_empty_when_no_candles(monkeypatch):
    monkeypatch.setattr(starts_job, "connection", lambda: _DummyConn())
    monkeypatch.setattr(starts_job, "select_latest_trade_date", lambda conn: None)
    monkeypatch.setattr(starts_job, "select_latest_base_dates", lambda conn: {})

    assert starts_job.incremental_starts(date(2026, 11, 24)) == {
        "daily": None,
        "period": None,
    }


@pytest.mark.parametrize(
    "extras, expected",
    [
        ([], None),
        ([{}, None], None),
        (
            [{}, {"changed_from": "2026-11-24"}, {"changed_from": "2024-12-24"}],
            date(2024, 12, 24),
        ),
    ],
)
def test_earliest_changed_from(extras, expected):
    assert starts_job.earliest_changed_from(extras) == expected


@pytest.mark.parametrize(
    "starts, expected",
    [
        ({"daily": "2026-12-10", "period": "2026-12-01"}, date(2026, 12, 1)),
        ({"daily": "2026-12-01", "period": "2026-12-10"}, date(2026, 12, 1)),
        ({"daily": None, "period": "2026-12-10"}, None),
        ({"daily": "2026-12-10", "period": None}, None),
    ],
)
def test_earliest_start(starts, expected):
    assert starts_job.earliest_start(starts) == expected


def test_dag_resolves_starts_before_computing():
    pytest.importorskip("airflow")
    os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-dagtest-"))
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS_DIR))
    assert not bag.import_errors
    dag = bag.dags["themes_candles_compute"]

    for task_id in ("compute_daily_candles", "compute_period_candles", "compute_change_rates"):
        assert "resolve_starts" in dag.get_task(task_id).upstream_task_ids
    assert dag.get_task("compute_period_candles").upstream_task_ids >= {"compute_daily_candles"}
    assert dag.get_task("compute_change_rates").upstream_task_ids >= {"compute_period_candles"}
