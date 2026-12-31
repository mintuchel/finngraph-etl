"""워크플로의 엔티티 단계(entity_extractor → entity_filter → triple_extractor) 연결 테스트.

LLM·jev 는 부르지 않는다 — 필터는 가짜 judge, 1~3단은 가짜 노드로 갈아끼운다.
"""

from __future__ import annotations

import asyncio

import pytest

pytest.importorskip(
    "pipelines.triples.ontology.predicate_dict",
    reason="비공개 ontology가 없는 체크아웃(CI)에서는 스킵",
)

from pipelines.stocks.matcher import MatcherEntry, StockMatcher  # noqa: E402
from pipelines.triples import workflow  # noqa: E402
from pipelines.triples.nodes.entity_filter import (  # noqa: E402
    EntityFilter,
    EntityJudgement,
    EntityJudgementList,
)


def _entry(stock_id: int, name: str) -> MatcherEntry:
    return MatcherEntry(stock_id=stock_id, ticker=str(stock_id), name=name)


LNF, SDI, DAESANG, KIWOOM = 1, 2, 3, 4
LG = 5
MATCHER = StockMatcher(
    {
        "엘앤에프": _entry(LNF, "엘앤에프"),
        "삼성SDI": _entry(SDI, "삼성SDI"),
        "대상": _entry(DAESANG, "대상"),
        "키움증권": _entry(KIWOOM, "키움증권"),
        "LG에너지솔루션": _entry(LG, "LG에너지솔루션"),
        "LG엔솔": _entry(LG, "LG에너지솔루션"),
    }
)

ARTICLE = (
    "엘앤에프는 삼성SDI와 양극재 공급 계약을 체결했다. "
    "임직원 대상으로 설명회를 열었다. 키움증권은 목표주가를 올렸다."
)


class _Extractor:
    """1단 자리 — 받은 엔티티를 기록하고 후보 없이 끝낸다."""

    def __init__(self):
        self.calls: list[tuple[str, list[tuple[str, int]]]] = []

    async def extract(self, text, entities):
        self.calls.append((text, [(e.text, e.stock_id) for e in entities]))
        return []


class _Evaluator:
    async def evaluate(self, text, candidates):
        return [], {}


def _workflow(roles: dict[str, str] | None = None, fail: bool = False):
    """(문서 하나를 돌리는 함수, 1단 기록, judge 호출 기록). roles 는 표기 → 역할."""
    judged: list[tuple] = []

    async def judge(title, text, candidates):
        judged.append((title, text, [c["surface"] for c in candidates]))
        if fail:
            raise RuntimeError("jev down")
        return EntityJudgementList(
            judgements=[
                EntityJudgement(
                    entity=c["surface"], role=(roles or {}).get(c["surface"], "not_company")
                )
                for c in candidates
            ]
        )

    extractor = _Extractor()

    def run(title, body):
        return asyncio.run(
            workflow.extract_document(
                title,
                body,
                entity_filter=EntityFilter(judge),
                extractor=extractor,
                evaluator=_Evaluator(),
                stock_matcher=MATCHER,
            )
        )

    return run, extractor, judged


TITLE = "엘앤에프, 공급 계약"
JOINED = f"{TITLE}\n{ARTICLE}"


def test_document_runs_extractor_then_filter_then_triple_extractor():
    roles = {"엘앤에프": "company", "삼성SDI": "company", "대상": "not_company"}
    run, extractor, judged = _workflow(roles)

    result = run(TITLE, ARTICLE)

    assert judged == [(TITLE, ARTICLE, ["엘앤에프", "삼성SDI", "대상", "키움증권"])]
    assert extractor.calls == [(JOINED, [("엘앤에프", LNF), ("삼성SDI", SDI)])]
    assert result.triplets == []
    assert {j.entity: j.role for j in result.found.judgements} == {
        "엘앤에프": "company",
        "삼성SDI": "company",
        "대상": "not_company",
        "키움증권": "not_company",
    }


def test_title_only_stock_becomes_an_entity():
    body = "양극재 공급 계약을 체결했다고 공시했다. 상대는 삼성SDI다."
    run, extractor, _ = _workflow({"엘앤에프": "company", "삼성SDI": "company"})

    run("엘앤에프, 공급 계약", body)

    assert extractor.calls == [
        (f"엘앤에프, 공급 계약\n{body}", [("엘앤에프", LNF), ("삼성SDI", SDI)])
    ]


def test_document_without_a_title_reads_the_body_alone():
    run, extractor, judged = _workflow({"엘앤에프": "company", "삼성SDI": "company"})

    run("", ARTICLE)

    assert judged[0][0] == "" and extractor.calls[0][0] == ARTICLE


def test_document_keeps_every_spelling_of_a_company_stock():
    body = "엘앤에프는 LG에너지솔루션에 공급한다. LG엔솔은 증설한다."
    roles = {"엘앤에프": "company", "LG에너지솔루션": "company", "LG엔솔": "not_company"}
    run, extractor, _ = _workflow(roles)

    run("제목", body)

    assert extractor.calls[0][1] == [("엘앤에프", LNF), ("LG에너지솔루션", LG), ("LG엔솔", LG)]


def test_title_stock_judged_not_the_company_is_dropped():
    """제목 종목이라도 회사로 판정되지 않으면 엔티티가 아니다 — 남은 종목이 모자라 1단 전에 끝난다."""
    run, extractor, judged = _workflow({"엘앤에프": "not_company", "삼성SDI": "company"})

    result = run(TITLE, ARTICLE)

    assert len(judged) == 1 and extractor.calls == []
    assert not result.triplets


def test_document_without_two_companies_ends_before_the_triple_extractor():
    run, extractor, judged = _workflow()

    result = run(TITLE, ARTICLE)

    assert len(judged) == 1 and extractor.calls == []
    assert not result.triplets


def test_document_with_one_stock_skips_the_filter_and_the_triple_extractor():
    run, extractor, judged = _workflow()

    result = run("엘앤에프 증설", "엘앤에프는 증설을 결정했다.")

    assert judged == [] and extractor.calls == []
    assert not result.triplets


def test_filter_failure_propagates_so_the_job_can_retry():
    run, extractor, _ = _workflow(fail=True)

    with pytest.raises(RuntimeError, match="jev down"):
        run(TITLE, ARTICLE)
    assert extractor.calls == []
