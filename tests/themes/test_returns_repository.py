"""themes.change_rate_1w/1m/3m 스냅샷. 2001년 날짜를 써서 실데이터와 섞이지 않게 한다."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

import pipelines.themes.jobs.compute_returns as job
from pipelines.themes.models import ThemeCandle
from pipelines.themes.repositories.theme_candles_daily import upsert_theme_daily_candles
from pipelines.themes.repositories.themes import update_period_change_rates

LATEST = date(2001, 6, 1)


def _theme(conn, name: str) -> int:
    return conn.execute("INSERT INTO themes (name) VALUES (%s) RETURNING id", (name,)).fetchone()[0]


def _candle(theme_id: int, day: date, close: str) -> ThemeCandle:
    c = Decimal(close)
    return ThemeCandle(theme_id, day, c, c, c, c, 10)


def _row(conn, theme_id: int):
    return conn.execute(
        "SELECT change_rate_1w, change_rate_1m, change_rate_3m, change_rate_base_date"
        " FROM themes WHERE id = %s",
        (theme_id,),
    ).fetchone()


def test_uses_previous_trading_day_and_nulls_when_missing(db_conn):
    theme_id = _theme(db_conn, "수익률테마1")
    upsert_theme_daily_candles(
        db_conn,
        [_candle(theme_id, LATEST - timedelta(days=8), "1000"), _candle(theme_id, LATEST, "1100")],
    )

    changed = update_period_change_rates(db_conn, [theme_id])

    assert changed == 1
    assert _row(db_conn, theme_id) == (Decimal("10.0000"), None, None, LATEST)
    assert update_period_change_rates(db_conn, [theme_id]) == 0


def test_handles_zero_close_and_all_three_windows(db_conn):
    theme_id = _theme(db_conn, "수익률테마2")
    upsert_theme_daily_candles(
        db_conn,
        [
            _candle(theme_id, LATEST - timedelta(days=90), "0"),
            _candle(theme_id, LATEST - timedelta(days=30), "2000"),
            _candle(theme_id, LATEST - timedelta(days=7), "2500"),
            _candle(theme_id, LATEST, "3000"),
        ],
    )

    update_period_change_rates(db_conn, [theme_id])

    assert _row(db_conn, theme_id) == (Decimal("20.0000"), Decimal("50.0000"), None, LATEST)


def test_skips_themes_without_candles(db_conn):
    theme_id = _theme(db_conn, "수익률테마3")

    assert update_period_change_rates(db_conn, [theme_id]) == 0
    assert _row(db_conn, theme_id) == (None, None, None, None)


def test_job_runs_over_all_themes_when_theme_ids_is_none(db_conn, bind_connection):
    bind_connection(job)
    theme_id = _theme(db_conn, "수익률테마4")
    upsert_theme_daily_candles(
        db_conn,
        [_candle(theme_id, LATEST - timedelta(days=7), "1000"), _candle(theme_id, LATEST, "900")],
    )

    assert job.compute_returns() >= 1
    assert _row(db_conn, theme_id)[0] == Decimal("-10.0000")
