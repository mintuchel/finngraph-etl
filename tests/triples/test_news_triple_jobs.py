"""뉴스 삼중항 단계별 job 단위 테스트. 워크플로 단계 함수와 DB 는 갈아끼운다."""

from __future__ import annotations

import asyncio
from contextlib import contextmanager
from datetime import date
from types import SimpleNamespace

import pytest

from pipelines.common.failures import FailureRateExceeded
from pipelines.triples import batch
from pipelines.triples.jobs import evaluate_news_triples as evaluate_job
from pipelines.triples.jobs import extract_news_candidates as extract_job
from pipelines.triples.jobs import filter_news_entities as filter_job
from pipelines.triples.models import CandidateTriple, Entity, Triplet
from pipelines.triples.workflow import EntityResult

LNF, SDI = Entity(text="엘앤에프", stock_id=1), Entity(text="삼성SDI", stock_id=2)
CANDIDATE = CandidateTriple(
    subject=LNF, object=SDI, predicate="SUPPLIES_TO", source_sentence="원문", clause="절"
)
TRIPLET = Triplet(
    subject=LNF,
    predicate="SUPPLIES_TO",
    object=SDI,
    source_sentence="원문",
    evidence="근거",
    tense="past_or_present_fact",
)
ITEM = {"news_id": 7, "title": "제목", "body": "본문"}


def _patch_stage(monkeypatch, job, name, result=None) -> list[tuple]:
    """job 이 부르는 워크플로 단계 함수를 가짜로 바꾼다. 받은 인자(노드 제외)가 쌓인다.
    제목이 "실패" 인 기사에서는 예외를 낸다."""
    calls: list[tuple] = []

    async def stage(node, *args):
        calls.append(args)
        if args[0] == "실패":
            raise RuntimeError("llm down")
        return result

    monkeypatch.setattr(job, name, stage)
    return calls


NODE = object()


def _patch_io(monkeypatch, job, *names) -> list[tuple]:
    """job 의 커넥션과 저장소 함수를 가짜로 바꾼다. 부른 순서대로 (이름, *인자)가 쌓인다."""
    writes: list[tuple] = []

    class FakeConn:
        @contextmanager
        def transaction(self):
            yield

    @contextmanager
    def fake_connection():
        yield FakeConn()

    monkeypatch.setattr(job, "connection", fake_connection)
    for name in names:
        monkeypatch.setattr(
            job, name, lambda conn, *args, _name=name: writes.append((_name, *args))
        )
    return writes


def test_filter_saves_entities_for_the_next_stage(monkeypatch):
    writes = _patch_io(monkeypatch, filter_job, "save_entities", "mark_extracted")
    found = EntityResult(mentions=[], entities=[LNF, SDI])
    calls = _patch_stage(monkeypatch, filter_job, "filter_entities", found)

    assert asyncio.run(filter_job._process_item(NODE, ITEM)) == "has_entities"
    assert calls == [("제목", "본문")]
    assert writes == [("save_entities", 7, [LNF, SDI])]


def test_filter_ends_the_article_when_fewer_than_two_stocks_remain(monkeypatch):
    """관계에는 종목 둘이 필요하다 — 행을 남기지 않고 FALSE 로 마킹해 LLM 을 부르지 않는다."""
    writes = _patch_io(monkeypatch, filter_job, "save_entities", "mark_extracted")
    one_stock_twice = EntityResult(mentions=[], entities=[LNF, Entity(text="L&F", stock_id=1)])
    _patch_stage(monkeypatch, filter_job, "filter_entities", one_stock_twice)

    outcome = asyncio.run(filter_job._process_item(NODE, ITEM))

    assert outcome == "too_few_stocks"
    assert writes == [("mark_extracted", 7, False)]


def test_extract_saves_candidates_for_the_next_stage(monkeypatch):
    writes = _patch_io(
        monkeypatch, extract_job, "save_candidates", "mark_extracted", "delete_stage"
    )
    calls = _patch_stage(monkeypatch, extract_job, "extract_candidates", [CANDIDATE])
    item = {**ITEM, "entities": [LNF, SDI]}

    assert asyncio.run(extract_job._process_item(NODE, item)) == "has_candidates"
    assert calls == [("제목", "본문", [LNF, SDI])]
    assert writes == [("save_candidates", 7, [CANDIDATE])]


def test_extract_ends_the_article_when_there_are_no_candidates(monkeypatch):
    writes = _patch_io(
        monkeypatch, extract_job, "save_candidates", "mark_extracted", "delete_stage"
    )
    _patch_stage(monkeypatch, extract_job, "extract_candidates", [])
    item = {**ITEM, "entities": [LNF, SDI]}

    assert asyncio.run(extract_job._process_item(NODE, item)) == "no_candidates"
    assert writes == [("mark_extracted", 7, False), ("delete_stage", 7)]


EVALUATE_ITEM = {
    **ITEM,
    "cluster_id": 70,
    "mentioned_at": date(2026, 10, 2),
    "candidates": [CANDIDATE],
}
EVALUATE_WRITES = ("insert_triples", "mark_extracted", "delete_stage")


def test_evaluate_dedupes_triplets_loads_marks_and_clears_the_stage(monkeypatch):
    writes = _patch_io(monkeypatch, evaluate_job, *EVALUATE_WRITES)
    calls = _patch_stage(monkeypatch, evaluate_job, "evaluate_candidates", ([], [TRIPLET, TRIPLET]))

    assert asyncio.run(evaluate_job._process_item(NODE, EVALUATE_ITEM)) == "has_triples"
    assert calls == [("제목", "본문", [CANDIDATE])]
    row = {
        "subject_stock_id": 1,
        "relation": "SUPPLIES_TO",
        "object_stock_id": 2,
        "item": None,
        "tense": "past_or_present_fact",
        "evidence": "근거",
        "source_sentence": "원문",
    }
    assert writes == [
        ("insert_triples", 70, 7, date(2026, 10, 2), [row]),
        ("mark_extracted", 7, True),
        ("delete_stage", 7),
    ]


def test_evaluate_marks_no_triples_when_every_candidate_is_rejected(monkeypatch):
    writes = _patch_io(monkeypatch, evaluate_job, *EVALUATE_WRITES)
    _patch_stage(monkeypatch, evaluate_job, "evaluate_candidates", ([], []))

    assert asyncio.run(evaluate_job._process_item(NODE, EVALUATE_ITEM)) == "no_triples"
    assert writes == [("mark_extracted", 7, False), ("delete_stage", 7)]


def test_evaluate_keeps_the_stage_when_insert_fails(monkeypatch):
    """적재가 DB 제약에 걸리면 마킹도 삭제도 하지 않는다 — 다음 런이 이 단계만 다시 한다."""
    writes = _patch_io(monkeypatch, evaluate_job, "mark_extracted", "delete_stage")

    def failing_insert(*args):
        raise RuntimeError("not null violation")

    monkeypatch.setattr(evaluate_job, "insert_triples", failing_insert)
    _patch_stage(monkeypatch, evaluate_job, "evaluate_candidates", ([], [TRIPLET]))

    with pytest.raises(RuntimeError):
        asyncio.run(evaluate_job._process_item(NODE, EVALUATE_ITEM))
    assert writes == []


JOBS = [
    (
        filter_job,
        "filter_news_entities",
        "select_unfiltered_items",
        ("filter_entities", EntityResult(mentions=[], entities=[LNF, SDI])),
        "EntityFilter",
        ("save_entities",),
    ),
    (
        extract_job,
        "extract_news_candidates",
        "select_unextracted_items",
        ("extract_candidates", [CANDIDATE]),
        "TripleExtractor",
        ("save_candidates",),
    ),
    (
        evaluate_job,
        "evaluate_news_triples",
        "select_unevaluated_items",
        ("evaluate_candidates", ([], [TRIPLET])),
        "TripleEvaluator",
        EVALUATE_WRITES,
    ),
]
JOB_PARAMS = "job, entry, select, stage, node, writers"


class _Node:
    async def aclose(self) -> None:
        pass


def _settings():
    return SimpleNamespace(cluster_promote_size=3, llm_max_concurrency=2)


@pytest.mark.parametrize(JOB_PARAMS, JOBS)
def test_failed_article_is_left_for_retry_and_the_rest_are_saved(
    monkeypatch, job, entry, select, stage, node, writers
):
    """호출이 실패한 기사는 아무것도 쓰지 않아 이 단계의 대상으로 남고, 성공한 기사는 저장된다.
    실패율이 10% 를 넘으면 task 는 실패한다."""
    writes = _patch_io(monkeypatch, job, *writers)
    _patch_stage(monkeypatch, job, *stage)
    ok = {**EVALUATE_ITEM, "entities": [LNF, SDI]}
    failing = {**ok, "news_id": 8, "title": "실패"}
    monkeypatch.setattr(job, select, lambda conn, *args: [ok, failing])
    monkeypatch.setattr(job, node, _Node)
    monkeypatch.setattr(batch, "get_settings", _settings)
    monkeypatch.setattr(filter_job, "get_settings", _settings)

    with pytest.raises(FailureRateExceeded):
        getattr(job, entry)()

    assert writes and all(7 in write and 8 not in write for write in writes)


@pytest.mark.parametrize(JOB_PARAMS, JOBS)
def test_job_without_items_builds_no_llm_chain(
    monkeypatch, job, entry, select, stage, node, writers
):
    """대상이 없으면 호출도 저장도 없이 끝난다. LLM 체인(과 그 API 키)을 요구하지 않는다."""
    writes = _patch_io(monkeypatch, job, *writers)

    def unexpected():
        raise AssertionError("대상이 없으면 LLM 체인을 만들지 않는다")

    monkeypatch.setattr(job, select, lambda conn, *args: [])
    monkeypatch.setattr(job, node, _Node if node == "EntityFilter" else unexpected)
    monkeypatch.setattr(filter_job, "get_settings", _settings)

    stats = getattr(job, entry)()

    assert stats["fetched"] == 0 and stats["failed"] == 0 and writes == []
