from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path

import pytest

import pipelines.stocks.jobs.backfill_daily_candles as backfill_job
import pipelines.stocks.jobs.ticker_chunks as chunks_mod
from pipelines.common.clients.http import Blocked, HttpError
from pipelines.common.failures import FailureRateExceeded, UpstreamDataMissing

SISE = (Path(__file__).parents[1] / "fixtures" / "naver" / "sise_005930.txt").read_text()
STOCK_IDS = {f"{i:06d}": i for i in range(1, 6)}


class _DummyConn:
    def __enter__(self):
        return None

    def __exit__(self, *exc_info):
        return False


@pytest.fixture
def committed(monkeypatch) -> list[str]:
    """upsert가 불린 종목을 순서대로 기록한다. 종목마다 커밋되는지 본다."""
    tickers: list[str] = []
    monkeypatch.setattr(backfill_job, "connection", lambda: _DummyConn())
    monkeypatch.setattr(backfill_job, "select_stock_ids", lambda conn, tickers: STOCK_IDS)
    monkeypatch.setattr(
        backfill_job,
        "upsert_daily_candles",
        lambda conn, ids, candles: tickers.append(candles[0].ticker),
    )
    return tickers


def _fake_fetch(errors: dict[str, Exception]):
    def fetch(client, ticker, start, end):
        if ticker in errors:
            raise errors[ticker]
        return SISE

    return fetch


def test_blocked_stops_and_keeps_earlier_tickers(monkeypatch, committed):
    monkeypatch.setattr(
        backfill_job, "fetch_sise", _fake_fetch({"000003": Blocked("429 /siseJson")})
    )

    with pytest.raises(Blocked):
        backfill_job.backfill_daily_candles(start=date(2026, 9, 1))

    assert committed == ["000001", "000002"]


def test_single_ticker_failure_is_skipped(monkeypatch, committed):
    monkeypatch.setattr(
        backfill_job, "fetch_sise", _fake_fetch({"000002": HttpError("404 /siseJson")})
    )

    with pytest.raises(FailureRateExceeded):
        backfill_job.backfill_daily_candles(start=date(2026, 9, 1))

    assert committed == ["000001", "000003", "000004", "000005"]


def test_ticker_chunks_split_sorted_targets(monkeypatch):
    monkeypatch.setattr(chunks_mod, "connection", lambda: _DummyConn())
    monkeypatch.setattr(chunks_mod, "select_collect_target_ids", lambda conn: STOCK_IDS)

    assert chunks_mod.ticker_chunks(size=2) == [
        ["000001", "000002"],
        ["000003", "000004"],
        ["000005"],
    ]


TODAY = date(2026, 12, 24)
YESTERDAY = date(2026, 12, 23)
TWO_YEARS_AGO = date(2024, 12, 24)


@pytest.fixture
def ranges(monkeypatch, committed) -> dict[str, tuple[date, date]]:
    """종목별로 fetch_sise 가 받은 (start, end)."""
    called: dict[str, tuple[date, date]] = {}

    def fetch(client, ticker, start, end):
        called[ticker] = (start, end)
        return SISE

    monkeypatch.setattr(backfill_job, "fetch_sise", fetch)
    monkeypatch.setattr(backfill_job, "today", lambda: TODAY)
    return called


def test_fetches_only_older_than_held(monkeypatch, ranges):
    monkeypatch.setattr(
        backfill_job, "select_earliest_trade_dates", lambda conn, ids: {1: date(2026, 6, 1)}
    )

    backfill_job.backfill_daily_candles()

    assert ranges["000001"] == (TWO_YEARS_AGO, date(2026, 5, 31))
    assert ranges["000002"] == (TWO_YEARS_AGO, YESTERDAY)


def test_skips_already_filled(monkeypatch, ranges):
    monkeypatch.setattr(
        backfill_job,
        "select_earliest_trade_dates",
        lambda conn, ids: {1: date(2024, 12, 30), 2: date(2025, 1, 1)},
    )

    backfill_job.backfill_daily_candles()

    assert "000001" not in ranges
    assert ranges["000002"] == (TWO_YEARS_AGO, date(2024, 12, 31))


def test_start_ignores_held(monkeypatch, ranges):
    def fail(conn, ids):
        raise AssertionError("시작일을 주면 보유 일봉을 보지 않는다")

    monkeypatch.setattr(backfill_job, "select_earliest_trade_dates", fail)

    backfill_job.backfill_daily_candles(start=date(2026, 9, 1))

    assert set(ranges.values()) == {(date(2026, 9, 1), YESTERDAY)}


@pytest.mark.parametrize(
    "given, expected",
    [(None, date(2026, 11, 24)), (date(2025, 3, 4), date(2025, 3, 4)), (YESTERDAY, YESTERDAY)],
)
def test_resolve_start(monkeypatch, given, expected):
    monkeypatch.setattr(backfill_job, "today", lambda: TODAY)

    assert backfill_job.resolve_start(given) == expected


def test_resolve_start_rejects_today(monkeypatch):
    monkeypatch.setattr(backfill_job, "today", lambda: TODAY)

    with pytest.raises(ValueError, match="어제까지"):
        backfill_job.resolve_start(TODAY)


def test_today_is_the_seoul_date(monkeypatch):
    class _Clock:
        @staticmethod
        def now(tz):
            return datetime(2026, 12, 21, 23, 30, tzinfo=UTC).astimezone(tz)

    monkeypatch.setattr(backfill_job, "datetime", _Clock)

    assert backfill_job.today() == date(2026, 12, 22)


@pytest.fixture
def held(monkeypatch) -> dict[int, date]:
    """stock_id → 가장 오래된 일봉. test 가 채운다."""
    earliest: dict[int, date] = {}
    monkeypatch.setattr(chunks_mod, "connection", lambda: _DummyConn())
    monkeypatch.setattr(
        chunks_mod,
        "select_collect_target_ids",
        lambda conn, tickers: {t: i for t, i in STOCK_IDS.items() if not tickers or t in tickers},
    )
    monkeypatch.setattr(chunks_mod, "select_earliest_trade_dates", lambda conn, ids: earliest)
    return earliest


def test_history_chunks_pick_only_short_history(held):
    held.update({1: date(2000, 1, 3), 2: date.today(), 3: date(2000, 1, 3), 4: date(2000, 1, 3)})

    assert chunks_mod.history_ticker_chunks(size=1) == [["000002"], ["000005"]]


def test_history_chunks_empty_when_all_filled(held):
    held.update(dict.fromkeys(STOCK_IDS.values(), date(2000, 1, 3)))

    assert chunks_mod.history_ticker_chunks() == []


def test_history_chunks_refetch_takes_filled_tickers(held):
    held.update(dict.fromkeys(STOCK_IDS.values(), date(2000, 1, 3)))

    assert chunks_mod.history_ticker_chunks(["000003"]) == [["000003"]]


def test_history_chunks_refetch_rejects_unknown_ticker(held):
    with pytest.raises(ValueError, match="999999"):
        chunks_mod.history_ticker_chunks(["000003", "999999"])


def test_history_chunks_fail_without_targets(monkeypatch, held):
    monkeypatch.setattr(chunks_mod, "select_collect_target_ids", lambda conn, tickers: {})

    with pytest.raises(UpstreamDataMissing, match="stocks_kr_master_sync"):
        chunks_mod.history_ticker_chunks()


def test_select_earliest_trade_dates(db_conn):
    from decimal import Decimal

    from pipelines.stocks.models import DailyCandle, MasterStock
    from pipelines.stocks.repositories.stock_candles_daily import (
        select_earliest_trade_dates,
        upsert_daily_candles,
    )
    from pipelines.stocks.repositories.stocks import select_stock_ids, upsert_stocks

    upsert_stocks(
        db_conn,
        [
            MasterStock("TST001", "KRTST0000001", "테스트1", "KOSPI"),
            MasterStock("TST002", "KRTST0000002", "테스트2", "KOSPI"),
        ],
    )
    ids = select_stock_ids(db_conn, ["TST001", "TST002"])
    one = Decimal("1")
    upsert_daily_candles(
        db_conn,
        ids,
        [
            DailyCandle("TST001", d, one, one, one, one, 1)
            for d in (date(2001, 1, 30), date(2001, 1, 29))
        ],
    )

    assert select_earliest_trade_dates(db_conn, list(ids.values())) == {
        ids["TST001"]: date(2001, 1, 29)
    }
