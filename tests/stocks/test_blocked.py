from __future__ import annotations

from pathlib import Path

import pytest

from pipelines.stocks import us_targets
from pipelines.stocks.jobs import sync_master
from pipelines.stocks.models import MasterStock, UsStock
from pipelines.stocks.transformers.blocked import (
    BLOCKED_TICKERS_CSV,
    InvalidBlockedTickersCsv,
    drop_blocked,
    load_blocked_tickers,
)


def _write_csv(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "blocked_tickers.csv"
    path.write_text("ticker,note\n" + body, encoding="utf-8")
    return path


def test_load_blocked_tickers_reads_both_markets_and_skips_blank_lines(tmp_path):
    path = _write_csv(tmp_path, "005930,국내\n\nNVDA,\nBRK B,공백 심볼\n0001A0,\n")

    assert load_blocked_tickers(path) == {"005930", "NVDA", "BRK B", "0001A0"}


def test_load_blocked_tickers_allows_header_only(tmp_path):
    assert load_blocked_tickers(_write_csv(tmp_path, "")) == frozenset()


@pytest.mark.parametrize("body", [",메모만\n", "nvda,\n", "NVDA,\nNVDA,\n"])
def test_load_blocked_tickers_rejects_malformed_rows(tmp_path, body):
    with pytest.raises(InvalidBlockedTickersCsv):
        load_blocked_tickers(_write_csv(tmp_path, body))


def test_load_blocked_tickers_rejects_wrong_header(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("symbol\nNVDA\n", encoding="utf-8")
    with pytest.raises(InvalidBlockedTickersCsv):
        load_blocked_tickers(path)


def test_shipped_blocked_csv_loads():
    load_blocked_tickers(BLOCKED_TICKERS_CSV)


def test_drop_blocked_keeps_order():
    a, b, c = (UsStock(t, t, "NASDAQ", t) for t in ("AAA", "BBB", "CCC"))

    assert drop_blocked([a, b, c], {"BBB"}) == [a, c]


def test_sync_master_skips_blocked_tickers(monkeypatch):
    """금지 종목은 수집 대상이든 아니든 upsert·기존 행 갱신 어디에도 넘기지 않는다."""
    master = [
        MasterStock("TST040", "KRTST0000040", "대상", "KOSPI", is_krx300=True),
        MasterStock("TST041", "KRTST0000041", "금지대상", "KOSPI", is_krx300=True),
        MasterStock("TST042", "KRTST0000042", "비대상", "KOSDAQ"),
        MasterStock("TST043", "KRTST0000043", "금지비대상", "KOSDAQ"),
    ]
    written: dict[str, list[str]] = {}

    class _Conn:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    monkeypatch.setattr(sync_master, "_fetch", lambda: master)
    monkeypatch.setattr(sync_master, "ensure_master_size", lambda stocks: None)
    monkeypatch.setattr(sync_master, "load_blocked_tickers", lambda: {"TST041", "TST043"})
    monkeypatch.setattr(sync_master, "connection", _Conn)
    monkeypatch.setattr(
        sync_master, "upsert_stocks", lambda conn, s: written.update(upsert=[x.ticker for x in s])
    )
    monkeypatch.setattr(
        sync_master,
        "update_existing_stocks",
        lambda conn, s: written.update(update=[x.ticker for x in s]),
    )

    assert sync_master.sync_master() == 1
    assert written == {"upsert": ["TST040"], "update": ["TST042"]}


def test_fetch_us_stocks_skips_blocked_tickers_even_if_pinned(monkeypatch):
    keep = UsStock("AAA", "유지", "NASDAQ", "AAA.O")
    blocked = UsStock("BBB", "금지", "NYSE", "BBB")
    monkeypatch.setattr(us_targets, "MARKET_EXCHANGES", ())
    monkeypatch.setattr(us_targets, "fetch_popular", lambda client: [])
    monkeypatch.setattr(us_targets, "load_pinned_us_stocks", lambda: [keep, blocked])
    monkeypatch.setattr(us_targets, "load_blocked_tickers", lambda: {"BBB"})

    assert us_targets.fetch_us_stocks(client=None) == [keep]
