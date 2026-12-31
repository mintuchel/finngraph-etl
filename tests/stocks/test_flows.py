from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

import pipelines.stocks.jobs.collect_investor_flows as flows_job
from pipelines.common.clients.http import Blocked
from pipelines.common.failures import FailureRateExceeded
from pipelines.stocks.extractors.naver import fetch_trend
from pipelines.stocks.models import MasterStock
from pipelines.stocks.repositories.stock_investor_flows import upsert_investor_flows
from pipelines.stocks.repositories.stocks import select_stock_ids, upsert_stocks
from pipelines.stocks.transformers.flows import parse_trend

FIXTURE = Path(__file__).parents[1] / "fixtures" / "naver" / "trend_005930.json"


def _fixture_items() -> list[dict]:
    return json.loads(FIXTURE.read_text())["items"]


def _item(traded_at: str, krx: dict | None, ratio: str | None = "46.11") -> dict:
    return {
        "localTradedAt": traded_at,
        "foreignHoldingStockQuantity": "2695961559",
        "foreignHoldingRatio": ratio,
        "krx": krx,
        "nxt": None,
    }


def test_parse_trend_maps_fields():
    rows = [
        _item(
            "2026-10-23",
            {
                "foreignNetVolume": "-868997",
                "organizationNetVolume": "627670",
                "individualNetVolume": "-61043",
                "closingPrice": "213500",
            },
        )
    ]

    flow = parse_trend(rows, "005930")[0]

    assert flow.trade_date == date(2026, 10, 23)
    assert (flow.individual_net_qty, flow.institution_net_qty, flow.foreign_net_qty) == (
        -61043,
        627670,
        -868997,
    )
    assert flow.foreign_hold_ratio == Decimal("46.1100")


def test_parse_trend_skips_days_without_krx_block():
    rows = [_item("2026-10-23", None), *_fixture_items()[:1]]

    flows = parse_trend(rows, "005930")

    assert [f.trade_date for f in flows] == [date(2026, 10, 23)]


def test_parse_trend_rejects_missing_fields():
    with pytest.raises(ValidationError):
        parse_trend([_item("2026-10-23", {"foreignNetVolume": "1"})], "005930")


class _FakeClient:
    """get_json 호출 파라미터를 기록하고, 페이지 size만큼 가짜 items를 돌려준다."""

    def __init__(self, total: int) -> None:
        self.total = total
        self.calls: list[dict] = []

    def get_json(self, url: str, params: dict) -> dict:
        self.calls.append(params)
        size, index = int(params["size"]), int(params["index"])
        start = size * index
        items = [_item(f"day-{n}", {}) for n in range(start, min(start + size, self.total))]
        return {"hasNext": start + size < self.total, "items": items}


def test_fetch_trend_single_page_when_within_max():
    client = _FakeClient(total=1000)

    items = fetch_trend(client, "005930", 10)

    assert len(items) == 10
    assert client.calls == [{"exchangeType": "krx", "size": "10", "index": "0"}]


def test_fetch_trend_splits_300_into_200_then_100():
    client = _FakeClient(total=1000)

    items = fetch_trend(client, "005930", 300)

    assert [i["localTradedAt"] for i in items][::299] == ["day-0", "day-299"]
    assert len(items) == 300
    assert client.calls == [
        {"exchangeType": "krx", "size": "200", "index": "0"},
        {"exchangeType": "krx", "size": "100", "index": "2"},
    ]


def test_fetch_trend_stops_when_no_more_pages():
    client = _FakeClient(total=150)

    items = fetch_trend(client, "005930", 300)

    assert len(items) == 150
    assert len(client.calls) == 1


def test_upsert_real_fixture(db_conn):
    upsert_stocks(db_conn, [MasterStock("TST001", "KRTST0000001", "테스트종목", "KOSPI")])
    ids = select_stock_ids(db_conn, ["TST001"])
    flows = parse_trend(_fixture_items(), "TST001")

    upsert_investor_flows(db_conn, ids, flows)
    upsert_investor_flows(db_conn, ids, flows)

    count = db_conn.execute(
        "SELECT count(*) FROM stock_investor_flows WHERE stock_id = %s", (ids["TST001"],)
    ).fetchone()[0]
    assert count == len(flows) == 3


class _DummyConn:
    def __enter__(self):
        return None

    def __exit__(self, *exc_info):
        return False


@pytest.mark.parametrize(("kwargs", "expected"), [({}, 300), ({"days": 10}, 10)])
def test_run_passes_days_as_page_size(monkeypatch, kwargs, expected):
    page_sizes: list[int] = []

    def fake_fetch_trend(client, ticker, page_size):
        page_sizes.append(page_size)
        return _fixture_items()

    monkeypatch.setattr(flows_job, "fetch_trend", fake_fetch_trend)
    monkeypatch.setattr(flows_job, "select_stock_ids", lambda conn, tickers: {"005930": 1})
    monkeypatch.setattr(flows_job, "upsert_investor_flows", lambda conn, ids, flows: None)
    monkeypatch.setattr(flows_job, "connection", lambda: _DummyConn())

    loaded = flows_job.collect_investor_flows(**kwargs)

    assert page_sizes == [expected]
    assert loaded == 3


def test_blocked_still_loads_collected_tickers(monkeypatch):
    def fake_fetch_trend(client, ticker, page_size):
        if ticker == "005930":
            raise Blocked("403 /trend")
        return _fixture_items()

    loaded: list = []
    monkeypatch.setattr(flows_job, "fetch_trend", fake_fetch_trend)
    monkeypatch.setattr(
        flows_job, "select_stock_ids", lambda conn, tickers: {"005930": 1, "000660": 2}
    )
    monkeypatch.setattr(
        flows_job, "upsert_investor_flows", lambda conn, ids, flows: loaded.extend(flows)
    )
    monkeypatch.setattr(flows_job, "connection", lambda: _DummyConn())

    with pytest.raises(Blocked):
        flows_job.collect_investor_flows()

    assert {f.ticker for f in loaded} == {"000660"}


def test_single_ticker_failure_keeps_other_tickers(monkeypatch):
    def fake_fetch_trend(client, ticker, page_size):
        if ticker == "000660":
            raise ValueError("bad payload")
        return _fixture_items()

    loaded: list = []
    monkeypatch.setattr(flows_job, "fetch_trend", fake_fetch_trend)
    monkeypatch.setattr(
        flows_job,
        "select_stock_ids",
        lambda conn, tickers: {"000660": 2, "005930": 1, "035420": 3},
    )
    monkeypatch.setattr(
        flows_job, "upsert_investor_flows", lambda conn, ids, flows: loaded.extend(flows)
    )
    monkeypatch.setattr(flows_job, "connection", lambda: _DummyConn())

    with pytest.raises(FailureRateExceeded):
        flows_job.collect_investor_flows()

    assert {f.ticker for f in loaded} == {"005930", "035420"}


@pytest.mark.parametrize(
    ("latest", "expected"),
    [
        (None, 300),
        (date(2026, 12, 23), 10),
        (date(2026, 12, 1), 23),
        (date(2025, 1, 1), 300),
    ],
)
def test_incremental_days(latest, expected):
    assert flows_job.incremental_days(latest, date(2026, 12, 24)) == expected


def test_run_incremental_uses_per_ticker_days(monkeypatch):
    days_by_ticker: dict[str, int] = {}

    def fake_fetch_trend(client, ticker, days):
        days_by_ticker[ticker] = days
        return _fixture_items()

    monkeypatch.setattr(flows_job, "fetch_trend", fake_fetch_trend)
    monkeypatch.setattr(
        flows_job, "select_stock_ids", lambda conn, tickers: {"000001": 1, "000002": 2}
    )
    monkeypatch.setattr(
        flows_job,
        "select_latest_flow_dates",
        lambda conn, stock_ids: {1: date(2026, 12, 23), 2: date(2026, 11, 24)},
    )
    monkeypatch.setattr(flows_job, "upsert_investor_flows", lambda conn, ids, flows: None)
    monkeypatch.setattr(flows_job, "connection", lambda: _DummyConn())
    monkeypatch.setattr(flows_job, "today", lambda: date(2026, 12, 24))

    flows_job.collect_investor_flows(incremental=True)

    assert days_by_ticker == {"000001": 10, "000002": 30}


def test_run_incremental_with_days_raises():
    with pytest.raises(ValueError, match="incremental"):
        flows_job.collect_investor_flows(days=10, incremental=True)


def test_select_latest_flow_dates(db_conn):
    from pipelines.stocks.repositories.stock_investor_flows import select_latest_flow_dates

    upsert_stocks(
        db_conn,
        [
            MasterStock("TST001", "KRTST0000001", "테스트1", "KOSPI"),
            MasterStock("TST002", "KRTST0000002", "테스트2", "KOSPI"),
        ],
    )
    ids = select_stock_ids(db_conn, ["TST001", "TST002"])
    flows = parse_trend(_fixture_items(), "TST001")
    upsert_investor_flows(db_conn, ids, flows)

    latest = select_latest_flow_dates(db_conn, list(ids.values()))

    assert latest == {ids["TST001"]: max(f.trade_date for f in flows)}
