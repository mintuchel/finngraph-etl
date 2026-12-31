"""뉴스 수집 DAG(정시·백필)의 task 배선. airflow 가 설치돼 있어야 한다(없으면 skip)."""

from __future__ import annotations

import os
import tempfile
from datetime import UTC, timedelta
from pathlib import Path

import pytest

pytest.importorskip("airflow")

DAGS_DIR = Path(__file__).resolve().parents[2] / "dags" / "news"
SEARCH = "search_articles"
DEDUPE = "dedupe_articles"
JUDGE = "process_chunk.judge_articles"
CRAWL = "process_chunk.crawl_articles"


@pytest.fixture(scope="module")
def dagbag():
    os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-dagtest-"))
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS_DIR))
    assert not bag.import_errors
    return bag


@pytest.mark.parametrize(
    "dag_id, select_task, dedupe_rule",
    [
        ("news_articles_collect", "select_stocks", "all_done"),
        ("news_articles_backfill", "select_backfill_stocks", "none_failed"),
    ],
)
def test_stock_chunks_search_then_article_chunks_judge_and_crawl(
    dagbag, dag_id, select_task, dedupe_rule
):
    dag = dagbag.dags[dag_id]

    assert dag.get_task(select_task).downstream_task_ids == {SEARCH}
    assert dag.get_task(SEARCH).downstream_task_ids == {DEDUPE}
    dedupe = dag.get_task(DEDUPE)
    assert "Mapped" not in type(dedupe).__name__
    assert dedupe.trigger_rule.value == dedupe_rule
    assert dedupe.downstream_task_ids == {JUDGE, CRAWL}
    assert dag.get_task(JUDGE).downstream_task_ids == {CRAWL}
    assert dag.get_task(CRAWL).downstream_task_ids == {"publish_articles"}

    search = dag.get_task(SEARCH)
    assert "Mapped" in type(search).__name__
    assert search.max_active_tis_per_dag == 1
    assert search.retries == 2
    for task_id in (JUDGE, CRAWL):
        task = dag.get_task(task_id)
        assert task.task_group.group_id == "process_chunk"
        assert type(task.task_group).__name__ == "MappedTaskGroup"
        assert task.max_active_tis_per_dag == 2
        assert task.retries == 2
    assert dag.get_task(CRAWL).retry_delay == timedelta(minutes=5)


@pytest.mark.parametrize(
    "dag_id, rule",
    [("news_articles_collect", "all_done"), ("news_articles_backfill", "none_failed")],
)
def test_both_dags_publish_articles_once_after_all_chunks(dagbag, dag_id, rule):
    """클러스터부터는 두 DAG 모두 news_articles_cluster 가 Asset 으로 이어받는다."""
    dag = dagbag.dags[dag_id]
    publish = dag.get_task("publish_articles")

    assert publish.trigger_rule.value == rule
    assert not publish.downstream_task_ids
    assert {outlet.uri for outlet in publish.outlets} == {"etl://news/articles"}
    for task_id in (SEARCH, DEDUPE, JUDGE, CRAWL):
        assert not dag.get_task(task_id).outlets


def test_scheduled_collect_runs_every_day_including_weekends(dagbag):
    """가장 긴 공백은 18시 → 다음 날 9시."""
    from datetime import datetime

    from croniter import croniter

    schedule = dagbag.dags["news_articles_collect"].schedule
    assert schedule == "0 9,12,15,18 * * *"
    runs = croniter(schedule, datetime(2026, 12, 18, 18, tzinfo=UTC))
    assert runs.get_next(datetime) == datetime(2026, 12, 19, 9, tzinfo=UTC)


def test_backfill_takes_only_the_period(dagbag):
    assert dict(dagbag.dags["news_articles_backfill"].params) == {"lookback_days": 200}


def test_scheduled_collect_takes_no_params(dagbag):
    assert dict(dagbag.dags["news_articles_collect"].params) == {}


@pytest.mark.parametrize("dag_id", ["news_articles_collect", "news_articles_backfill"])
def test_publish_articles_sums_chunks_and_skips_when_nothing_was_saved(dagbag, dag_id):
    from airflow.sdk.exceptions import AirflowSkipException

    publish = dagbag.dags[dag_id].get_task("publish_articles").python_callable

    saved = [{"saved": 2, "linked": 3}, {"saved": 0, "linked": 0}]
    assert publish(saved) == {"saved": 2, "linked": 3, "chunks": 2}
    with pytest.raises(AirflowSkipException):
        publish([{"saved": 0, "linked": 0}])


@pytest.mark.parametrize(
    "dag_id, kwargs, expected",
    [
        ("news_articles_collect", {}, {"lookback_days": 30}),
        (
            "news_articles_backfill",
            {"params": {"lookback_days": 45}},
            {"lookback_days": 45, "max_pages": 10},
        ),
    ],
)
def test_search_period_is_fixed_for_collect_and_a_param_for_backfill(
    dagbag, monkeypatch, dag_id, kwargs, expected
):
    import pipelines.news.jobs.search_articles as job

    calls = []
    monkeypatch.setattr(job, "search_articles", lambda ids, **kw: calls.append((ids, kw)) or {})

    dagbag.dags[dag_id].get_task(SEARCH).python_callable([1, 2], **kwargs)

    assert calls == [([1, 2], expected)]
