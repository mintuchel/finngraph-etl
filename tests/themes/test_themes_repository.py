from __future__ import annotations

import pytest

from pipelines.common.failures import FailureRateExceeded
from pipelines.stocks.models import MasterStock
from pipelines.stocks.repositories.stocks import select_stock_ids, upsert_stocks
from pipelines.themes.models import Theme, ThemeStock
from pipelines.themes.repositories.theme_stocks import select_theme_ids, upsert_theme_stocks
from pipelines.themes.repositories.themes import select_existing_themes, upsert_theme


def _load(conn, ids, theme: Theme) -> int:
    matched = [s for s in theme.stocks if s.ticker in ids]
    theme_id = upsert_theme(conn, theme.name, theme.description, list(theme.sources))
    upsert_theme_stocks(conn, theme_id, ids, matched)
    return theme_id


STOCKS = [
    MasterStock("TST001", "KRTST0000001", "테스트1", "KOSPI"),
    MasterStock("TST002", "KRTST0000002", "테스트2", "KOSDAQ"),
]


def _setup(conn) -> dict[str, int]:
    upsert_stocks(conn, STOCKS)
    return select_stock_ids(conn, ["TST001", "TST002"])


def _theme_rows(conn, name: str):
    return conn.execute(
        """SELECT t.description, t.sources, s.ticker, ts.reason
             FROM themes t LEFT JOIN theme_stocks ts ON ts.theme_id = t.id
             LEFT JOIN stocks s ON s.id = ts.stock_id
            WHERE t.name = %s ORDER BY s.ticker""",
        (name,),
    ).fetchall()


def test_upsert_theme_is_idempotent_and_unions_sources(db_conn):
    ids = _setup(db_conn)
    theme = Theme(
        name="테스트테마",
        sources=("judal",),
        description="설명",
        stocks=(ThemeStock("TST001", "테스트1", "사유1"), ThemeStock("TST002", "테스트2")),
    )

    first = _load(db_conn, ids, theme)
    again = _load(
        db_conn, ids, Theme(name="테스트테마", sources=("naver",), description="다른 설명")
    )

    assert first == again
    rows = _theme_rows(db_conn, "테스트테마")
    assert rows == [
        ("설명", ["judal", "naver"], "TST001", "사유1"),
        ("설명", ["judal", "naver"], "TST002", None),
    ]


def test_upsert_theme_stocks_fills_reason_only_when_null(db_conn):
    ids = _setup(db_conn)

    def load(reason):
        _load(
            db_conn,
            ids,
            Theme("사유테마", ("judal",), stocks=(ThemeStock("TST001", "테스트1", reason),)),
        )

    load(None)
    load("처음 사유")
    load("나중 사유")

    assert _theme_rows(db_conn, "사유테마")[0][3] == "처음 사유"


def test_load_themes_job_isolates_failed_theme_with_savepoint(
    db_conn, bind_connection, monkeypatch, tmp_path
):
    import pipelines.themes.jobs.load_themes as job
    from pipelines.themes.snapshots import write_snapshot

    ids = _setup(db_conn)
    path = write_snapshot(
        [
            Theme(
                "정상",
                ("judal",),
                stocks=(ThemeStock("TST001", "테스트1"), ThemeStock("없음", "x")),
            ),
            Theme("실패", ("judal",), stocks=(ThemeStock("TST002", "테스트2"),)),
        ],
        tmp_path / "merged.json",
    )
    bind_connection(job)
    monkeypatch.setattr(
        job, "select_stock_ids", lambda conn, tickers: {**ids, "TST002": 999_999_999}
    )

    with pytest.raises(FailureRateExceeded):
        job.load_themes(str(path))

    assert [r[2] for r in _theme_rows(db_conn, "정상")] == ["TST001"]
    assert _theme_rows(db_conn, "실패") == []
    assert select_existing_themes(db_conn)["정상"] == {"TST001"}


def test_select_theme_ids_only_themes_with_stocks(db_conn):
    ids = _setup(db_conn)
    with_stocks = _load(
        db_conn, ids, Theme("편입있음", ("judal",), stocks=(ThemeStock("TST001", "테스트1"),))
    )
    without = _load(db_conn, ids, Theme("편입없음", ("judal",)))

    assert with_stocks in select_theme_ids(db_conn)
    assert without not in select_theme_ids(db_conn)
    assert select_theme_ids(db_conn, [with_stocks, without]) == [with_stocks]
    assert select_existing_themes(db_conn)["편입없음"] == set()
