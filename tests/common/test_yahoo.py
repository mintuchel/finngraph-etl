from __future__ import annotations

from datetime import date

import pandas as pd
import pytest
from yfinance.exceptions import YFRateLimitError

import pipelines.common.clients.yahoo as yahoo
from pipelines.common.clients.http import Blocked, HttpError
from pipelines.common.fiscal import fiscal_year_of


def frame(symbols: dict[str, list[float | None]]) -> pd.DataFrame:
    index = pd.to_datetime(["2026-12-30", "2026-12-31"])
    parts = {
        s: pd.DataFrame({c: v for c in ("Open", "High", "Low", "Close", "Volume")}, index=index)
        for s, v in symbols.items()
    }
    return pd.concat(parts, axis=1)


def test_yahoo_symbol_maps_class_shares():
    assert [yahoo.yahoo_symbol(t) for t in ("NVDA", "BRK.B", "BF B")] == ["NVDA", "BRK-B", "BF-B"]


def test_download_daily_keys_by_ticker_and_drops_empty(monkeypatch):
    calls = []

    def download(symbols, **kwargs):
        calls.append((symbols, kwargs))
        return frame({"BRK-B": [500.0, None], "GONE": [None, None]})

    monkeypatch.setattr(yahoo.yf, "download", download)
    frames = yahoo.download_daily(["BRK.B", "GONE"], date(2025, 1, 1))

    assert list(frames) == ["BRK.B"]
    assert len(frames["BRK.B"]) == 1
    assert calls[0][1]["start"] == "2025-01-01" and calls[0][1]["auto_adjust"] is False


def test_download_daily_fails_when_everything_is_empty(monkeypatch):
    monkeypatch.setattr(yahoo.yf, "download", lambda *a, **k: frame({"A": [None, None]}))
    with pytest.raises(HttpError):
        yahoo.download_daily(["A"])


def test_rate_limit_becomes_blocked_and_config_is_restored():
    before = yahoo.yf.config.debug.hide_exceptions
    with pytest.raises(Blocked), yahoo.yahoo_errors():
        raise YFRateLimitError()
    assert yahoo.yf.config.debug.hide_exceptions == before


def test_krw_rates_fetches_each_currency_once(monkeypatch):
    calls = []

    def download(symbols, start=None):
        calls.append(symbols)
        return {symbols[0]: pd.DataFrame({"Close": [1330.0, 1331.5]})}

    monkeypatch.setattr(yahoo, "download_daily", download)
    rates = yahoo.KrwRates()
    assert (rates.get("USD"), rates.get("USD"), rates.get("KRW")) == (1331.5, 1331.5, 1.0)
    assert calls == [["USDKRW=X"]]


@pytest.mark.parametrize(
    "end, year",
    [
        (date(2026, 1, 25), 2026),
        (date(2026, 1, 31), 2026),
        (date(2026, 1, 3), 2025),
        (date(2025, 12, 31), 2025),
        (date(2026, 9, 26), 2026),
    ],
)
def test_fiscal_year_matches_across_sources(end, year):
    assert fiscal_year_of(end) == year
