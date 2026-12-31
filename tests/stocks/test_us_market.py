"""미국 일봉·연도별 투자지표·ISIN. DB 테스트는 끝나면 롤백한다."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pandas as pd
import pytest

import pipelines.stocks.jobs.us_daily_candles as job
from pipelines.common.failures import FailureRateExceeded, UpstreamDataMissing
from pipelines.stocks.extractors.naver_us import fetch_isins
from pipelines.stocks.models import (
    DOMESTIC_EXCHANGES,
    US_EXCHANGES,
    DailyCandle,
    MasterStock,
    UsStock,
    UsStockSnapshot,
)
from pipelines.stocks.repositories.stock_candles_daily import (
    select_first_trade_date,
    select_trading_days,
    upsert_daily_candles,
)
from pipelines.stocks.repositories.stock_candles_period import (
    select_latest_base_dates,
    select_stocks_behind_daily,
)
from pipelines.stocks.repositories.stock_valuations import (
    select_latest_fiscal_year,
    upsert_valuations,
)
from pipelines.stocks.repositories.stocks import (
    select_stock_ids_by_exchange,
    select_us_stock_ids,
    update_period_change_rates,
    upsert_stocks,
    upsert_us_stocks,
)
from pipelines.stocks.transformers.us import snapshot_in_krw
from pipelines.stocks.transformers.us_candles import change_rate, to_us_candles
from pipelines.stocks.transformers.us_valuations import financial_currency, to_us_valuations


class _DummyConn:
    def __enter__(self):
        return None

    def __exit__(self, *exc_info):
        return False


def _frame(closes: list[float]) -> pd.DataFrame:
    index = pd.date_range("2026-12-30", periods=len(closes))
    return pd.DataFrame(
        {"Open": closes, "High": closes, "Low": closes, "Close": closes, "Volume": 10.0},
        index=index,
    )


def _cell(value: str, krw: str) -> dict:
    return {"value": value, "krw": krw, "cx": None}


RATIOS = {
    "unit": "TWD(백만). %, 배 생략",
    "trTitleList": [
        {"isConsensus": "N", "key": k}
        for k in ("last12month", "2020.12.31", "2024.12.31", "2026.01.03")
    ],
    "rowList": [
        {
            "title": "EPS",
            "columns": {
                "last12month": _cell("491.09", "19,737"),
                "2024.12.31": _cell("-1.00", "-40"),
                "2026.01.03": _cell("331.38", "13,318"),
            },
        },
        {"title": "BPS", "columns": {"2026.01.03": _cell("1,044.86", "41,993")}},
        {
            "title": "PER",
            "columns": {
                "2024.12.31": _cell("136.31", "136.31"),
                "2026.01.03": _cell("34.66", "34.66"),
            },
        },
        {"title": "DPS", "columns": {"2026.01.03": _cell("109.99", "4,421")}},
        {"title": "배당성향", "columns": {"2026.01.03": _cell("33.19", "33.19")}},
    ],
}


def test_us_candles_and_change_rate():
    candles = to_us_candles(_frame([140.11, 136.67]), "NVDA")

    assert [c.trade_date for c in candles] == [date(2026, 12, 30), date(2026, 12, 31)]
    assert (candles[-1].close, candles[-1].trade_volume) == (Decimal("136.6700"), 10)
    assert candles[-1].trade_value is None
    assert change_rate(candles) == Decimal("-2.4552")
    assert change_rate(candles[:1]) is None


def test_annual_valuations_use_krw_and_skip_empty_years():
    valuations = {v.fiscal_year: v for v in to_us_valuations(RATIOS, "TSM")}

    assert set(valuations) == {2024, 2025}
    v = valuations[2025]
    assert (v.eps, v.bps, v.dps) == (Decimal("13318"), Decimal("41993"), Decimal("4421"))
    assert (v.per, v.payout_ratio, v.roe) == (
        Decimal("34.66"),
        Decimal("33.19"),
        Decimal("31.7148"),
    )
    assert valuations[2024].eps == Decimal("-40") and valuations[2024].per is None
    assert to_us_valuations({"unit": None, "rowList": None}, "X") == []


def test_financial_currency():
    assert financial_currency(RATIOS) == "TWD"
    assert financial_currency({}) is None


def test_snapshot_in_krw_uses_financial_currency_for_eps_and_usd_for_dps():
    none = dict.fromkeys(
        ("market_cap", "change_rate", "pbr", "roe", "week52_low", "div", "listed_shares")
    )
    snapshot = UsStockSnapshot(
        ticker="TSM", exchange="NYSE", per=Decimal("22.7"), eps=Decimal("491.09"),
        bps=Decimal("1349.16"), week52_high=Decimal("400"), dps=Decimal("4.46"), **none,
    )  # fmt: skip

    krw = snapshot_in_krw(snapshot, financial_rate=40.0, usd_rate=1330.0)
    assert (krw.eps, krw.bps, krw.dps) == (
        Decimal("19643.6"),
        Decimal("53966.4"),
        Decimal("5931.8"),
    )
    assert (krw.per, krw.week52_high) == (Decimal("22.7"), Decimal("400"))

    unknown = snapshot_in_krw(snapshot, financial_rate=None, usd_rate=1330.0)
    assert unknown.eps is None and unknown.bps is None and unknown.dps is not None


def test_fetch_isins_batches_and_skips_missing():
    calls = []

    class Client:
        def get_json(self, url, params):
            codes = params["reutersCodes"].split(",")
            calls.append(len(codes))
            return {
                "datas": [
                    {"reutersCode": c, "isinCode": f"US{c}" if c != "C0" else None} for c in codes
                ]
            }

    isins = fetch_isins(Client(), [f"C{i}" for i in range(60)])
    assert calls == [50, 10]
    assert "C0" not in isins and isins["C59"] == "USC59"


@pytest.fixture
def run(monkeypatch):
    saved: dict = {}
    monkeypatch.setattr(job, "connection", lambda: _DummyConn())
    monkeypatch.setattr(
        job, "select_us_stock_ids", lambda conn: {("NASDAQ", "NVDA"): 1, ("NYSE", "TSM"): 2}
    )
    monkeypatch.setattr(
        job, "upsert_daily_candles", lambda c, ids, rows: saved.update(candles=rows)
    )
    monkeypatch.setattr(job, "update_change_rates", lambda c, rates: saved.update(rates=rates))
    return saved


def test_quotes_store_only_the_latest_candle(monkeypatch, run):
    frames = {"NVDA": _frame([100, 110]), "TSM": _frame([200, 100])}
    monkeypatch.setattr(job, "download_daily", lambda batch, start: frames)

    assert job.collect_us_quotes() == 2
    assert {c.trade_date for c in run["candles"]} == {date(2026, 12, 31)}
    assert run["rates"] == {1: Decimal("10"), 2: Decimal("-50")}
    assert job.refresh_us_daily_candles(date(2026, 12, 1)) == []
    assert len(run["candles"]) == 4


def test_split_refetches_the_whole_history(monkeypatch, run):
    split = _frame([100, 10]).assign(**{"Stock Splits": [0.0, 10.0]})
    calls = []

    def download(batch, start):
        calls.append((batch, start))
        return {"NVDA": split, "TSM": _frame([1, 2])}

    monkeypatch.setattr(job, "download_daily", download)
    monkeypatch.setattr(job, "today", lambda: date(2027, 1, 1))

    assert job.refresh_us_daily_candles(date(2026, 12, 22)) == ["NVDA"]
    assert calls == [(["NVDA", "TSM"], date(2026, 12, 22)), (["NVDA"], date(2025, 1, 1))]


def test_backfill_only_fetches_stocks_without_full_history(monkeypatch, run):
    calls = []

    def download(batch, start):
        calls.append((batch, start))
        return {t: _frame([1, 2]) for t in batch}

    monkeypatch.setattr(job, "download_daily", download)
    monkeypatch.setattr(job, "today", lambda: date(2027, 1, 1))
    held = {1: date(2025, 1, 2), 2: date(2026, 12, 31)}
    monkeypatch.setattr(job, "select_earliest_trade_dates", lambda conn, ids: held)

    assert job.backfill_us_daily_candles() == 2
    assert job.backfill_us_daily_candles(["NVDA"]) == 2
    assert calls == [(["TSM"], date(2025, 1, 1)), (["NVDA"], date(2025, 1, 1))]
    held[2] = date(2025, 1, 2)
    assert job.backfill_us_daily_candles() == 0
    with pytest.raises(ValueError, match="ZZZZ"):
        job.backfill_us_daily_candles(["ZZZZ"])


def test_missing_tickers_count_as_failures(monkeypatch, run):
    monkeypatch.setattr(job, "download_daily", lambda batch, start: {"NVDA": _frame([1, 2])})
    with pytest.raises(FailureRateExceeded):
        job.collect_us_quotes()
    assert [c.ticker for c in run["candles"]] == ["NVDA"]


def test_no_us_stocks_is_an_upstream_problem(monkeypatch, run):
    monkeypatch.setattr(job, "select_us_stock_ids", lambda conn: {})
    with pytest.raises(UpstreamDataMissing, match="stocks_us_master_sync"):
        job.collect_us_quotes()


def test_resolve_us_start(monkeypatch):
    monkeypatch.setattr(job, "today", lambda: date(2027, 1, 1))
    assert job.resolve_us_start() == date(2026, 12, 22)
    assert job.resolve_us_start(date(2026, 1, 1)) == date(2026, 1, 1)
    with pytest.raises(ValueError):
        job.resolve_us_start(date(2027, 1, 1))


def _us(ticker, isin, exchange="NASDAQ"):
    return UsStock(ticker, "테스트", exchange, ticker, isin)


def _rows(db_conn, *tickers):
    return db_conn.execute(
        "SELECT ticker, isin FROM stocks WHERE ticker = ANY(%s) ORDER BY ticker", (list(tickers),)
    ).fetchall()


def test_isin_is_filled_updated_and_kept(db_conn):
    upsert_us_stocks(db_conn, [_us("ZZUA", None)])
    upsert_us_stocks(db_conn, [_us("ZZUA", "US0000000001")])
    assert _rows(db_conn, "ZZUA") == [("ZZUA", "US0000000001")]
    upsert_us_stocks(db_conn, [_us("ZZUA", None)])
    assert _rows(db_conn, "ZZUA") == [("ZZUA", "US0000000001")]
    upsert_us_stocks(db_conn, [_us("ZZUA", "US0000000002")])
    assert _rows(db_conn, "ZZUA") == [("ZZUA", "US0000000002")]


def test_symbol_change_keeps_the_row(db_conn):
    upsert_us_stocks(db_conn, [_us("ZZUA", "US0000000001")])
    before = select_us_stock_ids(db_conn)[("NASDAQ", "ZZUA")]
    upsert_us_stocks(db_conn, [_us("ZZUB", "US0000000001")])

    assert _rows(db_conn, "ZZUA", "ZZUB") == [("ZZUB", "US0000000001")]
    assert select_us_stock_ids(db_conn)[("NASDAQ", "ZZUB")] == before


def test_isin_held_by_another_row_does_not_break_the_sync(db_conn):
    upsert_us_stocks(db_conn, [_us("ZZUA", "US0000000001"), _us("ZZUB", None)])
    upsert_us_stocks(db_conn, [_us("ZZUB", "US0000000001")])
    assert _rows(db_conn, "ZZUA", "ZZUB") == [("ZZUA", "US0000000001"), ("ZZUB", None)]


def test_us_data_does_not_leak_into_domestic_queries(db_conn):
    """미국 일봉·지표가 국내 증분 시작일과 거래일 달력을 바꾸지 않는다."""
    upsert_us_stocks(db_conn, [_us("ZZUA", None)])
    upsert_stocks(db_conn, [MasterStock("TST001", "KRTST0000001", "테스트1", "KOSPI")])
    ids = {
        "ZZUA": select_us_stock_ids(db_conn)[("NASDAQ", "ZZUA")],
        "TST001": db_conn.execute("SELECT id FROM stocks WHERE ticker = 'TST001'").fetchone()[0],
    }
    one = Decimal(1)
    us_day, kr_day = date(2099, 12, 25), date(2099, 12, 21)
    upsert_daily_candles(
        db_conn,
        ids,
        [
            DailyCandle("ZZUA", date(1990, 1, 2), one, one, one, one, 1),
            DailyCandle("ZZUA", us_day, one, one, one, one, 1),
            DailyCandle("TST001", kr_day, one, one, one, one, 1),
        ],
    )
    for ticker, base_date in (("ZZUA", "2099-12-28"), ("TST001", "2099-12-21")):
        db_conn.execute(
            "INSERT INTO stock_candles_period (stock_id, period, base_date, close)"
            " VALUES (%s, 'W', %s, 1)",
            (ids[ticker], base_date),
        )
    upsert_valuations(db_conn, ids, [])
    db_conn.execute(
        "INSERT INTO stock_valuations (stock_id, fiscal_year) VALUES (%s, 2999)", (ids["ZZUA"],)
    )

    assert select_trading_days(db_conn, date(2099, 12, 1), date(2099, 12, 31)) == [kr_day]
    assert select_first_trade_date(db_conn) > date(1990, 1, 2)
    assert select_latest_base_dates(db_conn)["W"] == date(2099, 12, 21)
    assert select_latest_base_dates(db_conn, US_EXCHANGES)["W"] == date(2099, 12, 28)
    assert ids["ZZUA"] not in select_stocks_behind_daily(db_conn)
    assert ids["ZZUA"] in select_stocks_behind_daily(db_conn, US_EXCHANGES)
    assert ids["TST001"] not in select_stocks_behind_daily(db_conn, US_EXCHANGES)
    assert select_latest_fiscal_year(db_conn) != 2999
    assert ids["ZZUA"] in select_stock_ids_by_exchange(db_conn, US_EXCHANGES)
    assert select_stock_ids_by_exchange(db_conn, US_EXCHANGES, ["ZZUA", "TST001"]) == [ids["ZZUA"]]
    assert ids["ZZUA"] not in select_stock_ids_by_exchange(db_conn, DOMESTIC_EXCHANGES)

    update_period_change_rates(db_conn, exchanges=DOMESTIC_EXCHANGES)
    base = "SELECT change_rate_base_date FROM stocks WHERE id = %s"
    assert db_conn.execute(base, (ids["ZZUA"],)).fetchone()[0] is None
    update_period_change_rates(db_conn, exchanges=US_EXCHANGES)
    assert db_conn.execute(base, (ids["ZZUA"],)).fetchone()[0] == us_day
