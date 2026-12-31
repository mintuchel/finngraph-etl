"""관계 추출 후처리(build_candidate_triples·is_standalone_mention)와 TripletBuilder 단위 테스트 (LLM 호출 없음)."""

from __future__ import annotations

import pytest

pytest.importorskip(
    "pipelines.triples.ontology.predicate_dict",
    reason="비공개 ontology가 없는 체크아웃(CI)에서는 스킵",
)

from pipelines.triples.models import Entity  # noqa: E402


def _entity(text: str, stock_id: int = 1) -> Entity:
    return Entity(text=text, stock_id=stock_id)


def _raw_relation(subject: str, obj: str, sentence: str):
    from pipelines.triples.models import RawTriple

    return RawTriple(
        source_sentence=sentence,
        clause=sentence,
        predicate="OWNS_STAKE_IN",
        subject=subject,
        object=obj,
    )


def test_candidate_triples_keep_article_spelling_and_carry_stock_ids():
    from pipelines.triples.nodes.triple_extractor import build_candidate_triples
    from pipelines.triples.nodes.triplet_builder import TripletBuilder

    article = "삼전은 구글에 투자했다."
    entities = [
        _entity("삼전", stock_id=1),
        _entity("구글", stock_id=2),
    ]

    frames = build_candidate_triples([_raw_relation("삼전", "구글", article)], entities, article)

    assert [(frame.subject.text, frame.object.text) for frame in frames] == [("삼전", "구글")]

    annotated = [
        {
            **frame.model_dump(),
            "evidence": article,
            "tense": "past_or_present_fact",
        }
        for frame in frames
    ]
    from pipelines.triples.models import EvaluatedTriple

    triplets = TripletBuilder().build([EvaluatedTriple(**frame) for frame in annotated])

    assert [(t.subject.stock_id, t.predicate, t.object.stock_id) for t in triplets] == [
        (1, "OWNS_STAKE_IN", 2)
    ]


def test_two_spellings_of_one_company_are_dropped_as_self_relation():
    from pipelines.triples.models import EvaluatedTriple
    from pipelines.triples.nodes.triplet_builder import TripletBuilder

    frame = EvaluatedTriple(
        subject=_entity("삼전", stock_id=1),
        object=_entity("삼성전자", stock_id=1),
        predicate="OWNS_STAKE_IN",
        source_sentence="원문 문장",
        clause="절",
        evidence="근거 문장",
        tense="past_or_present_fact",
    )

    assert TripletBuilder().build([frame]) == []


def test_standalone_mention_accepts_bare_name_and_particles():
    from pipelines.triples.utils.text import is_standalone_mention

    assert is_standalone_mention("SK는 지분을 매각했다.", "SK")
    assert is_standalone_mention("LS의 자회사가 수주했다.", "LS")
    assert is_standalone_mention("한화에게 공급한다", "한화")
    assert is_standalone_mention("디오 측은 밝혔다", "디오")
    assert is_standalone_mention("태성은 심텍으로부터 구매의향서를 수령했다", "심텍")
    assert is_standalone_mention("쎄크가 한화에어로스페이스로부터 수주했다", "한화에어로스페이스")
    assert is_standalone_mention("계약 상대방은 삼성전자다.", "삼성전자")
    assert is_standalone_mention("삼성전자·SK하이닉스에 공급한다", "삼성전자")
    assert is_standalone_mention("삼성전자·SK하이닉스에 공급한다", "SK하이닉스")
    assert is_standalone_mention("현대차, 기아에 공급을 개시했다", "현대차")
    assert is_standalone_mention("에스티아이(039440)가 공시했다", "에스티아이")
    assert is_standalone_mention("현대오토에버는 현대자동차와 계약을 체결했다.", "현대차")


def test_standalone_mention_rejects_prefix_of_longer_name():
    from pipelines.triples.utils.text import is_standalone_mention

    assert not is_standalone_mention("SK텔링크는 HMM과 스타링크 공급 계약을 체결했다.", "SK")
    assert not is_standalone_mention("LS전선의 자회사 LS마린솔루션이 수주했다.", "LS")
    assert not is_standalone_mention("디오션자산운용이 인수한다.", "디오")
    assert not is_standalone_mention("SK에코플랜트가 지분을 매각한다.", "SK")
    assert not is_standalone_mention("에스케이SK가 아니다", "SK")
    assert is_standalone_mention("SK텔링크는 SK의 자회사다.", "SK")


def test_build_candidate_triples_drops_parent_standing_in_for_affiliate():
    from pipelines.triples.models import RawTriple
    from pipelines.triples.nodes.triple_extractor import build_candidate_triples

    article = "SK텔링크는 HMM과 스타링크 서비스 공급 계약을 체결했다고 밝혔다."
    entities = [
        Entity(text="SK", stock_id=505),
        Entity(text="HMM", stock_id=340),
    ]
    raw = RawTriple(
        source_sentence=article,
        clause="SK가 HMM에 스타링크 서비스를 공급한다.",
        predicate="SUPPLIES_TO",
        subject="SK",
        object="HMM",
        item="스타링크 서비스",
    )
    assert build_candidate_triples([raw], entities, article) == []
