from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pytest

from pipelines.common.clients.http import NotFound
from pipelines.common.failures import EndpointGone
from pipelines.stocks.extractors.naver_us import fetch_basic, fetch_market_top, fetch_popular
from pipelines.stocks.models import UsStock
from pipelines.stocks.repositories.stocks import (
    select_collect_target_ids,
    select_stock_ids,
    select_stock_names,
    select_us_stock_ids,
    update_us_snapshots,
    upsert_us_stocks,
)
from pipelines.stocks.transformers.us import (
    PINNED_US_STOCKS_CSV,
    InvalidPinnedUsStocksCsv,
    load_pinned_us_stocks,
    to_us_snapshot,
    to_us_stocks,
)

FIXTURES = Path(__file__).parents[1] / "fixtures" / "naver"
MARKET = json.loads((FIXTURES / "us_market_nsq.json").read_text())["stocks"]
POPULAR = json.loads((FIXTURES / "us_popular.json").read_text())["items"]
BASIC = json.loads((FIXTURES / "us_basic_NVDA.json").read_text())

NVDA = UsStock(ticker="NVDA", name="엔비디아", exchange="NASDAQ", reuters_code="NVDA.O")


def test_fetch_market_top_returns_stocks_rows():
    calls = []

    class Client:
        def get_json(self, url, params=None):
            calls.append((url, params))
            return json.loads((FIXTURES / "us_market_nsq.json").read_text())

    rows = fetch_market_top(Client(), "NASDAQ")

    assert calls == [
        (
            "https://api.stock.naver.com/stock/exchange/NASDAQ/marketValue",
            {"page": "1", "pageSize": "100"},
        )
    ]
    assert [r["reutersCode"] for r in rows] == ["AAPL.O", "NVDA.O"]


def _market_row(code, end_type="stock", exchange="NASDAQ"):
    return {"reutersCode": code, "stockEndType": end_type, "stockExchangeType": {"name": exchange}}


def test_fetch_market_top_keeps_only_nasdaq_nyse_stocks():
    class Client:
        def get_json(self, url, params=None):
            return {
                "stocks": [
                    _market_row("AAPL.O"),
                    _market_row("QQQ.O", end_type="etf"),
                    _market_row("TSM", exchange="NYSE"),
                    _market_row("POAS.K", exchange="AMEX"),
                ]
            }

    assert [r["reutersCode"] for r in fetch_market_top(Client(), "NASDAQ")] == ["AAPL.O", "TSM"]


def test_fetch_popular_keeps_only_nasdaq_nyse_stocks():
    def item(code, end_type, exchange):
        return {"price": {"itemCode": code, "stockEndType": end_type, "exchangeCode": exchange}}

    class Client:
        def get_json(self, url, params=None):
            return {
                "items": [
                    item("NVDA.O", "stock", "NASDAQ"),
                    item("TQQQ.O", "etf", "NASDAQ"),
                    item("ORCL.K", "stock", "NYSE"),
                    item("SOXL.K", "etf", "AMEX"),
                    item("POAS.K", "stock", "AMEX"),
                ]
            }

    assert [i["price"]["itemCode"] for i in fetch_popular(Client())] == ["NVDA.O", "ORCL.K"]


class _GoneClient:
    def get_json(self, url, params=None):
        raise NotFound(f"404 {url}")


@pytest.mark.parametrize("fetch", [lambda c: fetch_market_top(c, "NASDAQ"), fetch_popular])
def test_list_api_404_is_endpoint_gone(fetch):
    with pytest.raises(EndpointGone, match="404 https://"):
        fetch(_GoneClient())


def test_per_stock_404_stays_item_failure():
    with pytest.raises(NotFound):
        fetch_basic(_GoneClient(), "GONE.O")


def test_to_us_stocks_merges_market_and_popular_without_duplicates():
    stocks = to_us_stocks(MARKET, POPULAR)

    by_code = {s.reuters_code: s for s in stocks}
    assert len(stocks) == len(by_code) == 5
    assert by_code["AAPL.O"] == UsStock("AAPL", "애플", "NASDAQ", "AAPL.O")
    assert by_code["NVDA.O"] == NVDA
    assert by_code["TSM"].exchange == "NYSE"
    assert by_code["ORCL.K"] == UsStock("ORCL", "오라클", "NYSE", "ORCL.K")
    assert by_code["POAS.K"].exchange == "AMEX"


def test_to_us_stocks_rejects_unknown_exchange():
    row = {**MARKET[0], "stockExchangeType": {"code": "TSE"}}
    with pytest.raises(ValueError):
        to_us_stocks([row], [])


def test_to_us_stocks_appends_pinned_and_prefers_api_values():
    cbrs = UsStock("CBRS", "세레브라스", "NASDAQ", "CBRS.O")
    stale_nvda = UsStock("NVDA", "엔비디아(옛 이름)", "NASDAQ", "NVDA.O")

    stocks = to_us_stocks(MARKET, POPULAR, [cbrs, stale_nvda])

    by_code = {s.reuters_code: s for s in stocks}
    assert len(stocks) == 6
    assert by_code["CBRS.O"] == cbrs
    assert by_code["NVDA.O"] == NVDA


def _write_csv(tmp_path: Path, body: str) -> Path:
    path = tmp_path / "us_pinned_stocks.csv"
    path.write_text("reuters_code,ticker,name,exchange\n" + body, encoding="utf-8")
    return path


def test_load_pinned_us_stocks_reads_rows_and_skips_blank_lines(tmp_path):
    path = _write_csv(
        tmp_path, "CBRS.O,CBRS,세레브라스,NASDAQ\n\nBRKb.N,BRK B, 버크셔 해서웨이 ,NYSE\n"
    )

    assert load_pinned_us_stocks(path) == [
        UsStock("CBRS", "세레브라스", "NASDAQ", "CBRS.O"),
        UsStock("BRK B", "버크셔 해서웨이", "NYSE", "BRKb.N"),
    ]


@pytest.mark.parametrize(
    "body",
    [
        "CBRS.O,cbrs,세레브라스,NASDAQ\n",
        "CBRS.O,CBRS,,NASDAQ\n",
        "CBRS.O,CBRS,세레브라스,NSQ\n",
        ",CBRS,세레브라스,NASDAQ\n",
        "CBRS.O,CBRS,세레브라스,NASDAQ\nCBRS.O,CBRS,세레브라스,NASDAQ\n",
    ],
)
def test_load_pinned_us_stocks_rejects_malformed_rows(tmp_path, body):
    with pytest.raises(InvalidPinnedUsStocksCsv):
        load_pinned_us_stocks(_write_csv(tmp_path, body))


def test_load_pinned_us_stocks_rejects_wrong_header(tmp_path):
    path = tmp_path / "bad.csv"
    path.write_text("ticker,name,exchange\nCBRS,세레브라스,NASDAQ\n", encoding="utf-8")
    with pytest.raises(InvalidPinnedUsStocksCsv):
        load_pinned_us_stocks(path)


def test_shipped_pinned_csv_loads():
    load_pinned_us_stocks(PINNED_US_STOCKS_CSV)


def test_to_us_snapshot_maps_fields():
    s = to_us_snapshot(BASIC, "NASDAQ", "NVDA")

    assert (s.ticker, s.exchange) == ("NVDA", "NASDAQ")
    assert s.market_cap == 5359330019900000
    assert s.change_rate == Decimal("-4.3400")
    assert s.listed_shares == 24100000000
    assert (s.per, s.eps, s.pbr, s.bps) == (
        Decimal("20.9900"),
        Decimal("7.9200"),
        Decimal("17.5300"),
        Decimal("9.4800"),
    )
    assert s.roe == Decimal("83.5443")
    assert (s.week52_high, s.week52_low) == (Decimal("243.3700"), Decimal("148.8000"))
    assert (s.dps, s.div) == (Decimal("1.0000"), Decimal("0.6000"))


def test_to_us_snapshot_treats_na_and_missing_as_null():
    infos = [
        {"code": "per", "key": "PER", "value": "N/A"},
        {"code": "eps", "key": "EPS", "value": "-1.23"},
        {"code": "dividend", "key": "주당배당금", "value": None},
    ]
    s = to_us_snapshot(
        {**BASIC, "stockItemTotalInfos": infos, "marketValueKrwRaw": None}, "NASDAQ", "NVDA"
    )

    assert s.per is None and s.dps is None and s.div is None
    assert s.eps == Decimal("-1.2300")
    assert s.bps is None and s.roe is None
    assert s.market_cap is None


def test_us_stocks_upsert_and_snapshot(db_conn):
    stocks = [NVDA, UsStock("TSM", "TSMC ADR", "NYSE", "TSM")]
    upsert_us_stocks(db_conn, stocks)
    upsert_us_stocks(db_conn, [UsStock("NVDA", "엔비디아(신)", "NASDAQ", "NVDA.O")])

    ids = select_us_stock_ids(db_conn)
    assert {("NASDAQ", "NVDA"), ("NYSE", "TSM")} <= set(ids)
    assert all(exchange in ("NASDAQ", "NYSE", "AMEX") for exchange, _ in ids)
    row = db_conn.execute(
        "SELECT name, isin, is_krx300 FROM stocks WHERE id = %s", (ids[("NASDAQ", "NVDA")],)
    ).fetchone()
    assert row == (NVDA.name, None, False)

    update_us_snapshots(db_conn, ids, [to_us_snapshot(BASIC, "NASDAQ", "NVDA")])
    market_cap, per, roe = db_conn.execute(
        "SELECT market_cap, per, roe FROM stocks WHERE id = %s", (ids[("NASDAQ", "NVDA")],)
    ).fetchone()
    assert (market_cap, per, roe) == (5359330019900000, Decimal("20.9900"), Decimal("83.5443"))


def test_us_stock_moving_exchange_keeps_row_and_name(db_conn):
    """ticker 가 키다. 거래소를 옮기면 새 행을 만들지 않고 같은 행의 거래소만 고친다."""
    upsert_us_stocks(db_conn, [UsStock("ZZTS", "이전상장", "NYSE", "ZZTS")])
    upsert_us_stocks(db_conn, [UsStock("ZZTS", "이전상장(신)", "NASDAQ", "ZZTS.O")])

    rows = db_conn.execute("SELECT name, exchange FROM stocks WHERE ticker = 'ZZTS'").fetchall()
    assert rows == [("이전상장", "NASDAQ")]


def test_us_upsert_never_touches_a_domestic_row(db_conn):
    db_conn.execute(
        "INSERT INTO stocks (name, ticker, isin, exchange) "
        "VALUES ('국내', 'ZZKR', 'KRZZKR000001', 'KOSPI')"
    )
    upsert_us_stocks(db_conn, [UsStock("ZZKR", "미국", "NYSE", "ZZKR")])

    rows = db_conn.execute("SELECT name, exchange FROM stocks WHERE ticker = 'ZZKR'").fetchall()
    assert rows == [("국내", "KOSPI")]


def test_domestic_selects_skip_us_stocks(db_conn):
    from pipelines.stocks.repositories.stock_aliases import select_matcher_rows

    upsert_us_stocks(db_conn, [NVDA])
    db_conn.execute(
        "INSERT INTO stocks (name, ticker, exchange, is_krx300) VALUES ('테스트KR', '999990', 'KOSPI', true)"
    )

    assert "NVDA" not in select_stock_ids(db_conn)
    assert "NVDA" not in select_stock_ids(db_conn, ["NVDA", "999990"])
    assert "999990" in select_stock_ids(db_conn)
    assert "NVDA" not in select_collect_target_ids(db_conn, ["NVDA"])
    assert "NVDA" not in select_stock_names(db_conn)
    assert ("엔비디아", "NVDA") in {
        (alias, ticker) for alias, _, ticker, _ in select_matcher_rows(db_conn)
    }
