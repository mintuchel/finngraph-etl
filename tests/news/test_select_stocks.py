from __future__ import annotations

from contextlib import contextmanager

import pytest

import pipelines.news.jobs.select_backfill_stocks as backfill_job
import pipelines.news.jobs.select_stocks as job
from pipelines.common.failures import UpstreamDataMissing
from pipelines.news.jobs.stock_chunks import chunk_stock_ids


@pytest.fixture
def wired(monkeypatch):
    @contextmanager
    def fake_connection():
        yield object()

    for module in (job, backfill_job):
        monkeypatch.setattr(module, "connection", fake_connection)
    monkeypatch.setattr(job, "select_all_stock_ids", lambda conn: {"NVDA": 3, "005930": 1, "X": 2})
    monkeypatch.setattr(backfill_job, "select_krx100_stock_ids", lambda conn: list(range(1, 46)))


def test_select_stocks_uses_all_stocks(wired):
    assert job.select_stocks() == [[1, 2, 3]]


def test_select_stocks_chunks_every_stock(wired, monkeypatch):
    monkeypatch.setattr(job, "select_all_stock_ids", lambda conn: {str(i): i for i in range(1, 46)})
    chunks = job.select_stocks(chunk_size=20)
    assert [len(c) for c in chunks] == [20, 20, 5]


def test_chunk_stock_ids_uses_setting_by_default(monkeypatch):
    from pipelines.common import config

    monkeypatch.setenv("NEWS_COLLECT_CHUNK_SIZE", "3")
    config.get_settings.cache_clear()
    try:
        assert chunk_stock_ids([1, 2, 3, 4]) == [[1, 2, 3], [4]]
        assert chunk_stock_ids([1, 2, 3, 4], size=2) == [[1, 2], [3, 4]]
        assert chunk_stock_ids([]) == []
    finally:
        config.get_settings.cache_clear()


def test_select_stocks_fails_without_stocks(wired, monkeypatch):
    monkeypatch.setattr(job, "select_all_stock_ids", lambda conn: {})
    with pytest.raises(UpstreamDataMissing, match="stocks"):
        job.select_stocks()


def test_select_backfill_stocks_chunks_every_krx100_stock(wired):
    chunks = backfill_job.select_backfill_stocks(chunk_size=20)
    assert [len(c) for c in chunks] == [20, 20, 5]
