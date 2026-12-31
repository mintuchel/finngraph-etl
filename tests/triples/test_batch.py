"""process_concurrently·run_stage 단위 테스트."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from pipelines.common.failures import AuthError, FailureRateExceeded
from pipelines.triples import batch


@pytest.fixture(autouse=True)
def concurrency(monkeypatch):
    monkeypatch.setattr(batch, "get_settings", lambda: SimpleNamespace(llm_max_concurrency=2))


def test_results_keep_input_order():
    async def process(item):
        await asyncio.sleep(0.01 * (3 - item))
        return item * 10

    assert asyncio.run(batch.process_concurrently([1, 2, 3], process)) == [10, 20, 30]


def test_concurrency_is_capped_by_llm_max_concurrency():
    running = peak = 0

    async def process(item):
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await asyncio.sleep(0.01)
        running -= 1

    asyncio.run(batch.process_concurrently(range(6), process))
    assert peak == 2


def _items(count: int) -> list[dict]:
    return [{"news_id": i} for i in range(count)]


def test_run_stage_counts_outcomes_and_isolates_failures():
    async def process(item):
        if item["news_id"] == 0:
            raise RuntimeError("llm down")
        return "kept" if item["news_id"] % 2 else "dropped"

    stats = asyncio.run(batch.run_stage("stage", _items(10), process, ("kept", "dropped")))

    assert stats == {"fetched": 10, "kept": 5, "dropped": 4, "failed": 1}


def test_run_stage_fails_the_task_above_ten_percent():
    async def process(item):
        if item["news_id"] == 0:
            raise RuntimeError("llm down")
        return "kept"

    with pytest.raises(FailureRateExceeded):
        asyncio.run(batch.run_stage("stage", _items(2), process, ("kept",)))


def test_run_stage_lets_non_retryable_errors_through():
    async def process(item):
        raise AuthError("키가 틀렸다")

    with pytest.raises(AuthError):
        asyncio.run(batch.run_stage("stage", _items(1), process, ("kept",)))


def test_run_stage_without_items_reports_zeroes():
    async def process(item):
        raise AssertionError("부르지 않는다")

    stats = asyncio.run(batch.run_stage("stage", [], process, ("kept",)))

    assert stats == {"fetched": 0, "kept": 0, "failed": 0}
