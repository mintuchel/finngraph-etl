from __future__ import annotations

from pipelines.triples.models import CandidateTriple, Entity, RawEvaluation
from pipelines.triples.nodes.triple_evaluator import merge_evaluations


def _entity(name: str, stock_id: int) -> Entity:
    return Entity(text=name, stock_id=stock_id)


def _candidate(predicate: str = "SUPPLIES_TO", item: str | None = "양극재") -> CandidateTriple:
    return CandidateTriple(
        subject=_entity("에코프로비엠", 1),
        object=_entity("삼성SDI", 2),
        predicate=predicate,
        item=item,
        source_sentence="에코프로비엠은 삼성SDI에 양극재를 공급한다.",
        clause="에코프로비엠은 삼성SDI에 양극재를 공급한다.",
    )


def _evaluation(**overrides) -> RawEvaluation:
    base = dict(
        frame_index=0,
        subject="에코프로비엠",
        predicate="SUPPLIES_TO",
        object="삼성SDI",
        supported=True,
        reason="공급 관계가 본문에 서술됨",
        evidence="에코프로비엠은 삼성SDI에 양극재를 공급한다.",
        tense="past_or_present_fact",
    )
    base.update(overrides)
    return RawEvaluation(**base)


def test_supported_frame_passes_with_evidence_and_tense():
    frames, stats = merge_evaluations([_candidate()], [_evaluation()])
    assert len(frames) == 1
    assert frames[0].evidence == "에코프로비엠은 삼성SDI에 양극재를 공급한다."
    assert frames[0].tense == "past_or_present_fact"
    assert stats == {
        "dropped_evaluation_mismatch": 0,
        "dropped_unsupported": 0,
        "dropped_evidence_grounding": 0,
    }


def test_unsupported_frame_is_dropped_and_counted():
    frames, stats = merge_evaluations(
        [_candidate()],
        [_evaluation(supported=False, reason="공동 언급일 뿐", evidence=None, tense=None)],
    )
    assert frames == []
    assert stats["dropped_unsupported"] == 1


def test_supported_without_evidence_is_dropped():
    frames, stats = merge_evaluations([_candidate()], [_evaluation(evidence=None)])
    assert frames == []
    assert stats["dropped_unsupported"] == 1

    frames, stats = merge_evaluations([_candidate()], [_evaluation(tense=None)])
    assert frames == []
    assert stats["dropped_unsupported"] == 1


def test_echo_mismatch_is_dropped():
    frames, stats = merge_evaluations([_candidate()], [_evaluation(object="LG에너지솔루션")])
    assert frames == []
    assert stats["dropped_evaluation_mismatch"] == 1


def test_ungrounded_evidence_is_dropped():
    frames, stats = merge_evaluations([_candidate()], [_evaluation(evidence="두 회사가 계약했다.")])
    assert frames == []
    assert stats["dropped_evidence_grounding"] == 1
