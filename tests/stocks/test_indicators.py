from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest

from pipelines.stocks.models import MasterStock
from pipelines.stocks.repositories.stocks import select_stock_ids, update_indicators, upsert_stocks
from pipelines.stocks.transformers.indicators import to_indicators

FIXTURE = Path(__file__).parents[1] / "fixtures" / "naver" / "detail_005930.json"


def _detail(**overrides) -> dict:
    return {**json.loads(FIXTURE.read_text()), **overrides}


def test_to_indicators_maps_fields():
    s = to_indicators(_detail(), "005930")

    assert (s.per, s.eps, s.pbr) == (Decimal("12.0900"), Decimal("22292.0000"), Decimal("3.1300"))
    assert s.bps == Decimal("86051.8251")
    assert s.roe == Decimal("25.9053")
    assert (s.week52_high, s.week52_low) == (Decimal("374500.0000"), Decimal("84700.0000"))
    assert (s.dps, s.div) == (Decimal("1668.0000"), Decimal("0.6190"))
    assert s.listed_shares == 5846278608


def test_missing_shares_stay_null():
    assert to_indicators(_detail(listedStockCnt=None), "005930").listed_shares is None


def test_loss_and_no_dividend_stay_null():
    s = to_indicators(
        _detail(per=None, eps="-713.0", dividendAmount=None, dividendRate=None), "005930"
    )

    assert s.per is None
    assert s.eps == Decimal("-713.0000")
    assert s.roe < 0
    assert s.dps is None and s.div is None


def test_negative_bps_gives_null_roe():
    assert to_indicators(_detail(bps="-100"), "005930").roe is None
    assert to_indicators(_detail(bps="0"), "005930").roe is None


def test_roe_overflow_gives_null():
    assert to_indicators(_detail(eps="100000", bps="0.001"), "005930").roe is None


def test_update_indicators_leaves_quote_columns_alone(db_conn):
    from pipelines.stocks.models import StockQuote
    from pipelines.stocks.repositories.stocks import update_quotes

    upsert_stocks(db_conn, [MasterStock("TST001", "KRTST0000001", "테스트종목", "KOSPI")])
    ids = select_stock_ids(db_conn, ["TST001"])
    update_quotes(db_conn, ids, [StockQuote("TST001", Decimal("-1.67"), 900697086045000)])

    update_indicators(db_conn, ids, [to_indicators(_detail(), "TST001")])

    row = db_conn.execute(
        "SELECT per, eps, week52_high, div, listed_shares, change_rate, market_cap"
        " FROM stocks WHERE id = %s",
        (ids["TST001"],),
    ).fetchone()
    assert row == (
        Decimal("12.0900"),
        Decimal("22292.0000"),
        Decimal("374500.0000"),
        Decimal("0.6190"),
        5846278608,
        Decimal("-1.6700"),
        900697086045000,
    )


class _DummyConn:
    def __enter__(self):
        return None

    def __exit__(self, *exc_info):
        return False


def test_run_commits_each_ticker_before_blocked(monkeypatch):
    import pipelines.stocks.jobs.collect_indicators as indicators_job
    from pipelines.common.clients.http import Blocked

    def fake_fetch_detail(client, ticker):
        if ticker == "035420":
            raise Blocked("403 /detail")
        return _detail()

    written: list = []
    monkeypatch.setattr(indicators_job, "fetch_detail", fake_fetch_detail)
    monkeypatch.setattr(
        indicators_job, "select_stock_ids", lambda conn, tickers: {"005930": 1, "035420": 2}
    )
    monkeypatch.setattr(
        indicators_job, "update_indicators", lambda conn, ids, rows: written.extend(rows)
    )
    monkeypatch.setattr(indicators_job, "connection", lambda: _DummyConn())

    with pytest.raises(Blocked):
        indicators_job.collect_indicators()

    assert [s.ticker for s in written] == ["005930"]
