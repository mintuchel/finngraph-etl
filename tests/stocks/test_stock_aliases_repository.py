from __future__ import annotations

from pipelines.stocks.matcher import build_entries, load_entries
from pipelines.stocks.repositories.stock_aliases import select_matcher_rows, upsert_aliases


def _stock(conn, ticker: str, name: str) -> int:
    return conn.execute(
        "INSERT INTO stocks (name, ticker, exchange) VALUES (%s, %s, 'KOSPI') RETURNING id",
        (name, ticker),
    ).fetchone()[0]


def test_upsert_aliases_is_idempotent_and_moves_changed_rows(db_conn):
    a = _stock(db_conn, "T00001", "테스트전자(우)")
    b = _stock(db_conn, "T00002", "테스트화학")

    assert upsert_aliases(db_conn, [(a, "테전", "ABBR"), (b, "테화", "ABBR")]) == 2
    assert upsert_aliases(db_conn, [(a, "테전", "ABBR")]) == 0
    assert upsert_aliases(db_conn, [(b, "테전", "SLANG")]) == 1
    assert db_conn.execute(
        "SELECT stock_id, alias_type FROM stock_aliases WHERE alias = '테전'"
    ).fetchall() == [(b, "SLANG")]


def test_select_matcher_rows_puts_stock_names_first(db_conn):
    a = _stock(db_conn, "T00003", "테스트전자(우)")
    upsert_aliases(db_conn, [(a, "테전", "ABBR")])

    rows = [row for row in select_matcher_rows(db_conn) if row[1] == a]

    assert rows[0] == ("테스트전자", a, "T00003", "테스트전자")
    assert ("테전", a, "T00003", "테스트전자") in rows
    entries = build_entries(rows)
    assert entries["테전"].name == "테스트전자"
    assert load_entries(db_conn)["테전"].stock_id == a
