from __future__ import annotations

from pathlib import Path

import pytest

from pipelines.stocks.models import MasterStock
from pipelines.stocks.repositories.stocks import (
    select_collect_target_ids,
    select_stock_ids,
    select_stock_names,
    update_existing_stocks,
    upsert_stocks,
)
from pipelines.stocks.transformers.kis_master import (
    KOSDAQ_WIDTHS,
    KOSPI_WIDTHS,
    ensure_master_size,
    parse_master,
)

FIXTURES = Path(__file__).parents[1] / "fixtures" / "kis"


def test_widths_match_kis_field_counts():
    assert (len(KOSPI_WIDTHS), sum(KOSPI_WIDTHS)) == (70, 227)
    assert (len(KOSDAQ_WIDTHS), sum(KOSDAQ_WIDTHS)) == (64, 221)


def test_parse_kospi_drops_fund_and_preferred():
    stocks = parse_master((FIXTURES / "kospi_sample.mst").read_bytes(), "KOSPI")

    assert {s.ticker for s in stocks} == {"005930", "000660"}
    samsung = MasterStock(
        "005930", "KR7005930003", "삼성전자", "KOSPI", is_krx100=True, is_krx300=True
    )
    assert samsung in stocks


def test_collect_target_is_krx300_or_kosdaq150():
    base = ("TST000", "KRTST0000000", "테스트", "KOSPI")
    assert MasterStock(*base, is_krx300=True).is_collect_target
    assert MasterStock(*base, is_kosdaq150=True).is_collect_target
    assert not MasterStock(*base, is_krx100=True).is_collect_target


def test_parse_kosdaq_drops_spac_keeps_new_code():
    stocks = parse_master((FIXTURES / "kosdaq_sample.mst").read_bytes(), "KOSDAQ")

    tickers = {s.ticker for s in stocks}
    assert "0001A0" in tickers
    assert "0004Y0" not in tickers


def test_parse_kosdaq_reads_index_flags():
    rows = (FIXTURES / "kosdaq_sample.mst").read_bytes().decode("cp949").splitlines()
    from_end = sum(KOSDAQ_WIDTHS) - sum(KOSDAQ_WIDTHS[:25])
    flipped = [
        row[:-from_end] + "Y" + row[-from_end + 1 :] if row.startswith("0001A0") else row
        for row in rows
    ]

    stocks = parse_master("\n".join(flipped).encode("cp949"), "KOSDAQ")

    by_ticker = {s.ticker: s for s in stocks}
    assert by_ticker["0001A0"].is_kosdaq150
    assert not by_ticker["0001A0"].is_krx100
    assert not any(s.is_kosdaq150 for t, s in by_ticker.items() if t != "0001A0")


def test_sanity_guard_rejects_small_master():
    with pytest.raises(ValueError):
        ensure_master_size([MasterStock("005930", "KR7005930003", "삼성전자", "KOSPI")])


def test_upsert_moves_exchange_by_isin(db_conn):
    upsert_stocks(db_conn, [MasterStock("0001A0", "KR70001A0001", "덕양에너젠", "KOSDAQ")])
    upsert_stocks(db_conn, [MasterStock("0001A0", "KR70001A0001", "덕양에너젠", "KOSPI")])

    rows = db_conn.execute("SELECT exchange FROM stocks WHERE isin = 'KR70001A0001'").fetchall()
    assert rows == [("KOSPI",)]
    assert set(select_stock_ids(db_conn, ["0001A0"])) == {"0001A0"}


def test_upsert_updates_index_flags(db_conn):
    upsert_stocks(db_conn, [MasterStock("0001A0", "KR70001A0001", "덕양에너젠", "KOSDAQ")])
    upsert_stocks(
        db_conn,
        [MasterStock("0001A0", "KR70001A0001", "덕양에너젠", "KOSDAQ", is_kosdaq150=True)],
    )

    row = db_conn.execute(
        "SELECT is_krx100, is_krx300, is_kosdaq150 FROM stocks WHERE isin = 'KR70001A0001'"
    ).fetchone()
    assert row == (False, False, True)


def test_sync_keeps_existing_name(db_conn):
    """이미 있는 행은 이름을 덮어쓰지 않는다. 시장·플래그는 그대로 갱신한다."""
    upsert_stocks(db_conn, [MasterStock("TST030", "KRTST0000030", "원래이름", "KOSDAQ")])

    upsert_stocks(
        db_conn, [MasterStock("TST030", "KRTST0000030", "새이름", "KOSPI", is_krx300=True)]
    )
    row = db_conn.execute(
        "SELECT name, exchange, is_krx300 FROM stocks WHERE isin = 'KRTST0000030'"
    ).fetchone()
    assert row == ("원래이름", "KOSPI", True)

    update_existing_stocks(db_conn, [MasterStock("TST030", "KRTST0000030", "또새이름", "KOSPI")])
    row = db_conn.execute(
        "SELECT name, exchange, is_krx300 FROM stocks WHERE isin = 'KRTST0000030'"
    ).fetchone()
    assert row == ("원래이름", "KOSPI", False)


def test_update_existing_stocks_never_inserts(db_conn):
    """지수에서 빠진 종목: 이미 있으면 플래그를 내리되 행은 남기고, 없으면 만들지 않는다."""
    upsert_stocks(
        db_conn,
        [MasterStock("TST010", "KRTST0000010", "편입종목", "KOSDAQ", is_kosdaq150=True)],
    )

    update_existing_stocks(
        db_conn,
        [
            MasterStock("TST010", "KRTST0000010", "편입종목", "KOSDAQ", is_kosdaq150=False),
            MasterStock("TST011", "KRTST0000011", "비편입종목", "KOSDAQ"),
        ],
    )

    assert set(select_stock_ids(db_conn, ["TST010", "TST011"])) == {"TST010"}
    row = db_conn.execute("SELECT is_kosdaq150 FROM stocks WHERE isin = 'KRTST0000010'").fetchone()
    assert row == (False,)


def test_select_collect_target_ids_filters_by_index_unless_tickers_given(db_conn):
    upsert_stocks(
        db_conn,
        [
            MasterStock("TST020", "KRTST0000020", "KRX300", "KOSPI", is_krx300=True),
            MasterStock("TST021", "KRTST0000021", "코스닥150", "KOSDAQ", is_kosdaq150=True),
            MasterStock("TST022", "KRTST0000022", "비편입", "KOSPI", is_krx100=True),
        ],
    )

    targets = select_collect_target_ids(db_conn)
    assert {"TST020", "TST021"} <= set(targets)
    assert "TST022" not in targets
    assert set(select_collect_target_ids(db_conn, ["TST022", "TST020"])) == {"TST022", "TST020"}


def test_select_stock_names_skips_unknown_tickers(db_conn):
    upsert_stocks(db_conn, [MasterStock("TST001", "KRTST0000001", "테스트1", "KOSPI")])

    assert select_stock_names(db_conn, ["TST001", "999999"]) == {"TST001": "테스트1"}
