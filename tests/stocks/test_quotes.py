from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

import pipelines.stocks.jobs.collect_quotes as quotes_job
from pipelines.common.clients.http import Blocked, HttpError
from pipelines.common.failures import AuthError, FailureRateExceeded
from pipelines.stocks.extractors.naver import QUOTES_BATCH_SIZE, fetch_quotes
from pipelines.stocks.transformers.quotes import to_candle, to_quote

FIXTURE = Path(__file__).parents[1] / "fixtures" / "naver" / "quotes_005930_000660.json"
DATAS = {d["itemCode"]: d for d in json.loads(FIXTURE.read_text())["datas"]}


def _data(ticker: str = "005930", **overrides) -> dict:
    return {**DATAS[ticker], **overrides}


def test_to_candle_reads_raw_fields_of_the_regular_session():
    c = to_candle(_data("000660"), "000660")

    assert c.trade_date == date(2026, 11, 13)
    assert (c.open, c.high, c.low, c.close) == (
        Decimal("1292000.0000"),
        Decimal("1317000.0000"),
        Decimal("1201000.0000"),
        Decimal("1233000.0000"),
    )
    assert c.trade_volume == 3199812
    assert c.trade_value == 3993736


def test_to_candle_ignores_display_strings():
    c = to_candle(_data(closePrice="n/a", openPrice=None), "005930")
    assert c.close == Decimal("209000.0000")


def test_missing_trade_value_stays_null():
    assert to_candle(_data(accumulatedTradingValueRaw=None), "005930").trade_value is None


def test_trading_halt_gives_no_candle():
    data = _data(
        openPriceRaw="0", highPriceRaw="0", lowPriceRaw="0", accumulatedTradingVolumeRaw="0"
    )
    assert to_candle(data, "044380") is None


def test_missing_price_is_rejected():
    data = _data()
    del data["closePriceRaw"]
    with pytest.raises(ValidationError):
        to_candle(data, "005930")


def test_to_quote_maps_change_rate_and_market_cap():
    q = to_quote(_data("000660"), "000660")
    assert q.change_rate == Decimal("-1.6700")
    assert q.market_cap == 900697086045000


def test_to_quote_survives_a_trading_halt():
    q = to_quote(_data(openPriceRaw="0", fluctuationsRatioRaw="0.00"), "044380")
    assert q.change_rate == Decimal("0.0000")


def test_fetch_quotes_joins_tickers_and_caps_the_batch():
    calls = []

    class _Client:
        def get_json(self, url, params=None, headers=None):
            calls.append(url)
            return {"datas": [{"itemCode": "005930"}]}

    assert fetch_quotes(_Client(), ["005930", "000660"]) == [{"itemCode": "005930"}]
    assert calls == ["https://polling.finance.naver.com/api/realtime/domestic/stock/005930,000660"]
    with pytest.raises(ValueError):
        fetch_quotes(_Client(), [f"{i:06d}" for i in range(QUOTES_BATCH_SIZE + 1)])


STOCK_IDS = {f"{i:06d}": i for i in range(1, 6)}


class _DummyConn:
    def __enter__(self):
        return None

    def __exit__(self, *exc_info):
        return False


@pytest.fixture
def committed(monkeypatch) -> list[list[str]]:
    """upsert 가 불린 배치의 종목을 순서대로 기록한다. 배치마다 커밋되는지 본다."""
    batches: list[list[str]] = []
    monkeypatch.setattr(quotes_job, "connection", lambda: _DummyConn())
    monkeypatch.setattr(quotes_job, "select_collect_target_ids", lambda conn, tickers: STOCK_IDS)
    monkeypatch.setattr(
        quotes_job,
        "upsert_daily_candles",
        lambda conn, ids, candles: batches.append([c.ticker for c in candles]),
    )
    monkeypatch.setattr(quotes_job, "update_quotes", lambda conn, ids, quotes: None)
    return batches


def _fake_fetch(errors: dict[str, Exception] | None = None, drop: set[str] = frozenset()):
    """배치의 첫 종목이 errors 에 있으면 그 배치 호출이 실패한다. drop 종목은 응답에서 뺀다."""
    errors = errors or {}

    def fetch(client, tickers):
        if tickers[0] in errors:
            raise errors[tickers[0]]
        return [_data(itemCode=t) for t in tickers if t not in drop]

    return fetch


def test_batches_are_committed_one_by_one(monkeypatch, committed):
    monkeypatch.setattr(quotes_job, "fetch_quotes", _fake_fetch())

    assert quotes_job.collect_quotes(batch_size=2) == 5
    assert committed == [["000001", "000002"], ["000003", "000004"], ["000005"]]


def test_blocked_stops_and_keeps_earlier_batches(monkeypatch, committed):
    monkeypatch.setattr(quotes_job, "fetch_quotes", _fake_fetch({"000003": Blocked("403 /quotes")}))

    with pytest.raises(Blocked):
        quotes_job.collect_quotes(batch_size=2)

    assert committed == [["000001", "000002"]]


def test_auth_error_stops_instead_of_counting_as_a_failed_batch(monkeypatch, committed):
    """키가 틀리면 남은 배치도 전부 실패한다. 실패율로 세며 끝까지 돌지 않고 그 자리에서 멈춘다."""
    monkeypatch.setattr(quotes_job, "fetch_quotes", _fake_fetch({"000003": AuthError("401 /q")}))

    with pytest.raises(AuthError):
        quotes_job.collect_quotes(batch_size=2)

    assert committed == [["000001", "000002"]]


def test_failed_batch_counts_every_ticker_and_the_rest_continues(monkeypatch, committed):
    monkeypatch.setattr(
        quotes_job, "fetch_quotes", _fake_fetch({"000003": HttpError("500 /quotes")})
    )

    with pytest.raises(FailureRateExceeded):
        quotes_job.collect_quotes(batch_size=2)

    assert committed == [["000001", "000002"], ["000005"]]


def test_ticker_missing_from_the_response_is_a_failure(monkeypatch, committed):
    monkeypatch.setattr(quotes_job, "fetch_quotes", _fake_fetch(drop={"000002"}))

    with pytest.raises(FailureRateExceeded):
        quotes_job.collect_quotes(batch_size=5)

    assert committed == [["000001", "000003", "000004", "000005"]]


def test_halted_ticker_is_skipped_without_failure_but_its_quote_is_written(monkeypatch, committed):
    quoted: list[str] = []
    monkeypatch.setattr(
        quotes_job,
        "update_quotes",
        lambda conn, ids, quotes: quoted.extend(q.ticker for q in quotes),
    )

    def fetch(client, tickers):
        return [
            _data(itemCode=t, **({"openPriceRaw": "0"} if t == "000004" else {})) for t in tickers
        ]

    monkeypatch.setattr(quotes_job, "fetch_quotes", fetch)

    assert quotes_job.collect_quotes(batch_size=5) == 4
    assert committed == [["000001", "000002", "000003", "000005"]]
    assert quoted == ["000001", "000002", "000003", "000004", "000005"]
