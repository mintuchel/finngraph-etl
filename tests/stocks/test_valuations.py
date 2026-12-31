from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

import pipelines.stocks.jobs.collect_annual_valuations as valuations_job
from pipelines.common.failures import AuthError, FailureRateExceeded
from pipelines.stocks.models import MasterStock
from pipelines.stocks.repositories.stock_valuations import upsert_valuations
from pipelines.stocks.repositories.stocks import select_stock_ids, upsert_stocks
from pipelines.stocks.transformers.valuations import to_valuations

YEAR = 2025


def _record(ticker="005930", bps=86051, per=12.09, pbr=3.13, eps=22292, div=0.62, dps=1668):
    return {
        "ticker": ticker,
        "BPS": bps,
        "PER": per,
        "PBR": pbr,
        "EPS": eps,
        "DIV": div,
        "DPS": dps,
    }


def test_roe_and_payout_are_computed():
    v = to_valuations([_record()], YEAR)[0]

    assert v.fiscal_year == YEAR
    assert v.roe == Decimal("25.9056")
    assert v.payout_ratio == Decimal("7.4825")
    assert v.per == Decimal("12.0900")


def test_loss_company_gets_nulls():
    v = to_valuations([_record(per=0, eps=0, div=0, dps=0)], YEAR)[0]

    assert v.eps is None and v.per is None
    assert v.roe is None and v.payout_ratio is None
    assert v.bps == Decimal("86051.0000")
    assert v.dps == Decimal("0.0000")


def test_payout_ratio_overflow_gives_null():
    v = to_valuations([_record(eps=1, dps=100000)], YEAR)[0]
    assert v.payout_ratio is None
    assert v.eps == Decimal("1.0000")


def test_roe_overflow_gives_null():
    v = to_valuations([_record(bps=1, eps=100000)], YEAR)[0]
    assert v.roe is None
    assert v.bps == Decimal("1.0000")


def test_zero_bps_gives_null_roe():
    v = to_valuations([_record(bps=0)], YEAR)[0]
    assert v.bps is None and v.roe is None


def test_all_zero_frame_is_holiday():
    zero = _record(bps=0, per=0, pbr=0, eps=0, div=0, dps=0)
    assert to_valuations([zero, dict(zero, ticker="000660")], YEAR) == []


def test_upsert_valuations(db_conn):
    upsert_stocks(db_conn, [MasterStock("TST001", "KRTST0000001", "테스트종목", "KOSPI")])
    ids = select_stock_ids(db_conn, ["TST001"])
    valuations = to_valuations([_record(ticker="TST001"), _record(ticker="TST999")], YEAR)

    upsert_valuations(db_conn, ids, valuations)
    upsert_valuations(db_conn, ids, valuations)

    rows = db_conn.execute(
        "SELECT count(*) FROM stock_valuations s JOIN stocks t ON t.id = s.stock_id "
        "WHERE t.ticker LIKE 'TST%%'"
    ).fetchone()[0]
    assert rows == 1


class _DummyConn:
    """DB/네트워크 없이 job의 제어 흐름만 검증하기 위한 가짜 connection()."""

    def __enter__(self):
        return None

    def __exit__(self, *exc_info):
        return False


def _fake_trading_days(days: list[date]):
    def _inner(start: date, end: date) -> list[date]:
        return days

    return _inner


def _patch_job_io(monkeypatch, *, fetch_fundamentals=None, days: list[date], stock_ids=None):
    if fetch_fundamentals:
        monkeypatch.setattr(valuations_job, "fetch_fundamentals", fetch_fundamentals)
    monkeypatch.setattr(valuations_job, "_trading_days", _fake_trading_days(days))
    monkeypatch.setattr(
        valuations_job, "select_collect_target_ids", lambda conn, tickers: stock_ids or {}
    )
    monkeypatch.setattr(valuations_job, "upsert_valuations", lambda conn, ids, vals: None)
    monkeypatch.setattr(valuations_job, "connection", lambda: _DummyConn())


def _year_ends(years) -> list[date]:
    return [d for y in years for d in (date(y, 12, 27), date(y, 12, 28))]


def test_fetches_last_trading_day_of_each_year(monkeypatch):
    calls: list[date] = []

    def fake_fetch(day: date) -> list[dict]:
        calls.append(day)
        return [_raw_record()]

    _patch_job_io(
        monkeypatch,
        fetch_fundamentals=fake_fetch,
        days=_year_ends([2023, 2024]),
        stock_ids={"005930": 1},
    )

    loaded = valuations_job.collect_annual_valuations(None, 2023, 2024)

    assert sorted(calls) == [date(2023, 12, 28), date(2024, 12, 28)]
    assert loaded == 2


def test_year_missing_from_calendar_raises(monkeypatch):
    _patch_job_io(monkeypatch, days=_year_ends([2023]))

    with pytest.raises(RuntimeError):
        valuations_job.collect_annual_valuations(None, 2023, 2024)


def test_current_year_is_rejected(monkeypatch):
    _patch_job_io(monkeypatch, days=[])

    with pytest.raises(ValueError):
        valuations_job.collect_annual_valuations(None, 2023, date.today().year)


def test_preflight_failure_raises_immediately_and_fetches_once(monkeypatch):
    days = _year_ends([2022, 2023, 2024])
    calls: list[date] = []

    def fake_fetch(day: date) -> list[dict]:
        calls.append(day)
        raise RuntimeError("KRX_ID/KRX_PW가 비어 있다")

    _patch_job_io(monkeypatch, fetch_fundamentals=fake_fetch, days=days)

    with pytest.raises(RuntimeError):
        valuations_job.collect_annual_valuations(None, 2022, 2024)

    assert calls == [date(2024, 12, 28)]


def test_five_consecutive_failures_abort(monkeypatch):
    years = range(2015, 2025)
    calls: list[date] = []

    def fake_fetch(day: date) -> list[dict]:
        calls.append(day)
        if day.year == 2024:
            return [_raw_record()]
        raise RuntimeError("로그인 실패")

    _patch_job_io(
        monkeypatch,
        fetch_fundamentals=fake_fetch,
        days=_year_ends(years),
        stock_ids={"005930": 1},
    )

    with pytest.raises(FailureRateExceeded):
        valuations_job.collect_annual_valuations(None, 2015, 2024)

    assert len(calls) == 1 + valuations_job.MAX_CONSECUTIVE_FAILURES


def test_non_retryable_error_aborts_on_the_first_year(monkeypatch):
    """연속 실패 5회를 채우지 않는다 — 영구 오류는 첫 해에서 그대로 올린다."""
    calls: list[date] = []

    def fake_fetch(day: date) -> list[dict]:
        calls.append(day)
        if day.year == 2024:
            return [_raw_record()]
        raise AuthError("401 KRX")

    _patch_job_io(
        monkeypatch,
        fetch_fundamentals=fake_fetch,
        days=_year_ends(range(2015, 2025)),
        stock_ids={"005930": 1},
    )

    with pytest.raises(AuthError):
        valuations_job.collect_annual_valuations(None, 2015, 2024)

    assert len(calls) == 2


def test_intermittent_failures_below_threshold_complete_normally(monkeypatch):
    years = range(2000, 2020)
    fail_years = {2000, 2010}

    def fake_fetch(day: date) -> list[dict]:
        if day.year in fail_years:
            raise RuntimeError("일시적 실패")
        return [_raw_record()]

    _patch_job_io(
        monkeypatch,
        fetch_fundamentals=fake_fetch,
        days=_year_ends(years),
        stock_ids={"005930": 1},
    )

    loaded = valuations_job.collect_annual_valuations(None, 2000, 2019)

    assert loaded == len(years) - len(fail_years)


def _raw_record(ticker="005930"):
    return {
        "ticker": ticker,
        "BPS": 86051,
        "PER": 12.09,
        "PBR": 3.13,
        "EPS": 22292,
        "DIV": 0.62,
        "DPS": 1668,
    }


@pytest.mark.parametrize(
    ("latest", "expected"),
    [
        (2024, 2025),
        (2025, 2025),
        (2022, 2023),
        (2030, 2025),
        (None, valuations_job.DEFAULT_START_YEAR),
    ],
)
def test_incremental_start_year(monkeypatch, latest, expected):
    monkeypatch.setattr(valuations_job, "connection", lambda: _DummyConn())
    monkeypatch.setattr(valuations_job, "select_latest_fiscal_year", lambda conn: latest)

    assert valuations_job.incremental_start_year(date(2026, 12, 24)) == expected


def test_select_latest_fiscal_year(db_conn):
    from pipelines.stocks.repositories.stock_valuations import select_latest_fiscal_year

    upsert_stocks(db_conn, [MasterStock("TST001", "KRTST0000001", "테스트1", "KOSPI")])
    stock_id = select_stock_ids(db_conn, ["TST001"])["TST001"]
    db_conn.execute(
        "INSERT INTO stock_valuations (stock_id, fiscal_year) VALUES (%s, 2998), (%s, 2999)",
        (stock_id, stock_id),
    )

    assert select_latest_fiscal_year(db_conn) == 2999


def test_select_tickers_without_valuations(db_conn):
    from pipelines.stocks.models import DailyCandle
    from pipelines.stocks.repositories.stock_candles_daily import upsert_daily_candles
    from pipelines.stocks.repositories.stock_valuations import select_tickers_without_valuations

    def stock(n: int, **flags) -> MasterStock:
        return MasterStock(f"TST00{n}", f"KRTST000000{n}", f"테스트{n}", "KOSPI", **flags)

    upsert_stocks(
        db_conn,
        [
            stock(1, is_krx300=True),
            stock(2, is_krx300=True),
            stock(3, is_krx300=True),
            stock(4),
        ],
    )
    ids = select_stock_ids(db_conn, [f"TST00{n}" for n in range(1, 5)])
    one = Decimal("1")
    days = {1: date(2025, 12, 30), 2: date(2025, 12, 30), 3: date(2026, 1, 2), 4: date(2025, 1, 2)}
    upsert_daily_candles(
        db_conn,
        ids,
        [DailyCandle(f"TST00{n}", day, one, one, one, one, 1) for n, day in days.items()],
    )
    db_conn.execute(
        "INSERT INTO stock_valuations (stock_id, fiscal_year) VALUES (%s, 2025)", (ids["TST002"],)
    )

    found = select_tickers_without_valuations(db_conn, date(2026, 1, 1))

    assert [t for t in found if t.startswith("TST")] == ["TST001"]


def test_dag_resolves_the_start_year_before_collecting():
    """시작 연도는 앞 task 가 한 번 정한다. 수집 task 가 retry 될 때 다시 읽으면, 앞 시도가 넣은
    최신 연도 때문에 실패한 앞쪽 연도를 건너뛴다."""
    import os
    import tempfile
    from pathlib import Path

    pytest.importorskip("airflow")
    os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-dagtest-"))
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(Path(__file__).resolve().parents[2] / "dags" / "stocks"))
    assert not bag.import_errors
    dag = bag.dags["stocks_kr_valuations_annual_collect"]

    assert dag.get_task("collect_annual_valuations").upstream_task_ids == {"resolve_start_year"}
