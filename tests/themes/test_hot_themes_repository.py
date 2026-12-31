from __future__ import annotations

from datetime import date
from decimal import Decimal

import pipelines.themes.jobs.rank_hot_themes as job
from pipelines.themes.repositories.hot_themes import (
    select_hot_themes,
    select_latest_theme_ids,
    sync_hot_themes,
)

D = date(2099, 3, 2)


def _theme(conn, name: str, rates: dict[date, str]) -> int:
    theme_id = conn.execute(
        "INSERT INTO themes (name) VALUES (%s) RETURNING id", (name,)
    ).fetchone()[0]
    for day, rate in rates.items():
        conn.execute(
            "INSERT INTO theme_candles_daily (theme_id, trade_date, close, change_rate)"
            " VALUES (%s, %s, 1000, %s)",
            (theme_id, day, Decimal(rate)),
        )
    return theme_id


def _rows(conn, trade_date: date) -> list[int]:
    return [
        t
        for (t,) in conn.execute(
            "SELECT theme_id FROM hot_themes WHERE trade_date = %s ORDER BY theme_id",
            (trade_date,),
        ).fetchall()
    ]


def test_select_hot_themes_picks_top_risers_and_top_fallers_of_latest_trade_date(db_conn):
    a = _theme(db_conn, "핫A", {D: "5.5", date(2099, 3, 1): "9.9"})
    b = _theme(db_conn, "핫B", {D: "7.0"})
    _theme(db_conn, "핫C", {D: "1.0"})
    d = _theme(db_conn, "핫D", {D: "-8.0"})
    e = _theme(db_conn, "핫E", {D: "-2.0"})
    _theme(db_conn, "핫F", {D: "-0.5"})

    trade_date, theme_ids = select_hot_themes(db_conn, 2)

    assert trade_date == D
    assert theme_ids == [b, a, d, e]


def test_select_hot_themes_excludes_zero_and_does_not_fill_short_side(db_conn):
    a = _theme(db_conn, "핫A", {D: "3"})
    b = _theme(db_conn, "핫B", {D: "2"})
    _theme(db_conn, "핫C", {D: "1"})
    _theme(db_conn, "핫Z", {D: "0"})
    d = _theme(db_conn, "핫D", {D: "-1"})

    _, theme_ids = select_hot_themes(db_conn, 2)

    assert theme_ids == [a, b, d]


def test_sync_hot_themes_adds_new_keeps_existing_and_drops_missing(db_conn):
    a = _theme(db_conn, "핫A", {})
    b = _theme(db_conn, "핫B", {})
    c = _theme(db_conn, "핫C", {})

    assert sync_hot_themes(db_conn, D, [a, b]) == 2
    created_a = db_conn.execute(
        "SELECT created_at FROM hot_themes WHERE trade_date = %s AND theme_id = %s", (D, a)
    ).fetchone()[0]

    assert sync_hot_themes(db_conn, D, [c, a]) == 2

    assert _rows(db_conn, D) == sorted([a, c])
    assert db_conn.execute(
        "SELECT created_at FROM hot_themes WHERE trade_date = %s AND theme_id = %s", (D, a)
    ).fetchone() == (created_a,)


def test_sync_hot_themes_with_empty_set_clears_trade_date(db_conn):
    a = _theme(db_conn, "핫A", {})
    sync_hot_themes(db_conn, D, [a])
    assert sync_hot_themes(db_conn, D, []) == 0
    assert _rows(db_conn, D) == []


def test_rank_hot_themes_job_splits_count_in_half(db_conn, monkeypatch):
    from contextlib import contextmanager

    @contextmanager
    def same():
        yield db_conn

    monkeypatch.setattr(job, "connection", same)
    far = date(2099, 6, 1)
    a = _theme(db_conn, "핫A", {far: "3"})
    _theme(db_conn, "핫B", {far: "2"})
    d = _theme(db_conn, "핫D", {far: "-4"})
    _theme(db_conn, "핫E", {far: "-1"})

    assert job.rank_hot_themes(count=3) == 2
    assert select_latest_theme_ids(db_conn) == sorted([a, d])
