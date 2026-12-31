"""삼중항 엔티티 필터 단위 테스트. jev 는 부르지 않는다."""

from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest

from pipelines.triples.models import Mention
from pipelines.triples.nodes.entity_filter import (
    KEPT_ROLES,
    THRESHOLDS,
    EntityFilter,
    EntityJudgement,
    EntityJudgementList,
    build_state,
    decide,
    kept_stock_ids,
    token_is_name,
    tokens_with,
)
from pipelines.triples.prompts import entity_filter as questions


def _mention(stock_id: int, name: str, surface: str | None = None) -> Mention:
    return Mention(text=surface or name, stock_id=stock_id, name=name)


def _judgement(entity: str, role: str) -> EntityJudgement:
    return EntityJudgement(entity=entity, role=role)


def _verdict(*pairs: tuple[str, str]) -> EntityJudgementList:
    return EntityJudgementList(judgements=[_judgement(entity, role) for entity, role in pairs])


def test_only_company_is_kept():
    assert KEPT_ROLES == {"company"}


def test_only_stocks_with_a_company_surface_pass():
    candidates = [_mention(300, "삼성SDI"), _mention(400, "대상"), _mention(500, "삼성전자")]

    passed = kept_stock_ids(
        candidates,
        [
            _judgement("삼성SDI", "company"),
            _judgement("대상", "not_company"),
            _judgement("삼성전자", "company"),
        ],
    )

    assert passed == {300, 500}


def test_surfaces_the_judge_skipped_are_dropped():
    candidates = [_mention(300, "삼성SDI"), _mention(400, "포스코퓨처엠")]

    assert kept_stock_ids(candidates, [_judgement("삼성SDI", "company")]) == {300}


def test_names_outside_the_input_are_ignored():
    passed = kept_stock_ids(
        [_mention(300, "삼성SDI")],
        [_judgement("삼성SDI", "company"), _judgement("테슬라", "company")],
    )

    assert passed == {300}


def test_first_judgement_wins_and_echo_is_stripped():
    passed = kept_stock_ids(
        [_mention(300, "삼성SDI")],
        [_judgement(" 삼성SDI ", "not_company"), _judgement("삼성SDI", "company")],
    )

    assert passed == set()


async def _kept(entity_filter: EntityFilter, title: str, text: str, candidates) -> list[Mention]:
    kept, _ = await entity_filter.filter(title, text, candidates)
    return kept


def test_filter_gives_judge_headline_and_text_and_keeps_company_mentions():
    seen: list[tuple] = []

    async def judge(title, text, candidates):
        seen.append((title, text, candidates))
        return _verdict(("삼성SDI", "company"), ("대상", "not_company"))

    candidates = [_mention(300, "삼성SDI"), _mention(400, "대상")]

    kept = asyncio.run(
        _kept(
            EntityFilter(judge),
            "엘앤에프, 양극재 공급",
            "엘앤에프가 삼성SDI에 공급한다.",
            candidates,
        )
    )

    assert kept == [_mention(300, "삼성SDI")]
    assert seen == [
        (
            "엘앤에프, 양극재 공급",
            "엘앤에프가 삼성SDI에 공급한다.",
            [{"name": "삼성SDI", "surface": "삼성SDI"}, {"name": "대상", "surface": "대상"}],
        )
    ]


def test_filter_keeps_every_spelling_of_a_stock_when_any_spelling_is_company():
    async def judge(title, text, candidates):
        return _verdict(("LG엔솔", "not_company"), ("LG에너지솔루션", "company"))

    candidates = [
        _mention(300, "LG에너지솔루션", "LG엔솔"),
        _mention(300, "LG에너지솔루션"),
        _mention(500, "삼성전자"),
    ]

    kept = asyncio.run(_kept(EntityFilter(judge), "제목", "본문", candidates))

    assert [m.text for m in kept] == ["LG엔솔", "LG에너지솔루션"]


def test_filter_keeps_a_background_company():
    """수혜의 근거로 인용된 회사도 회사가 맞으면 남긴다 — 관계가 있는지는 추출 LLM 이 정한다."""

    async def judge(title, text, candidates):
        return _verdict(("삼성전자", "company"))

    kept = asyncio.run(_kept(EntityFilter(judge), "제목", "본문", [_mention(500, "삼성전자")]))

    assert kept == [_mention(500, "삼성전자")]


def test_filter_drops_a_surface_that_is_not_the_company():
    async def judge(title, text, candidates):
        return _verdict(("대상", "not_company"))

    kept = asyncio.run(_kept(EntityFilter(judge), "제목", "본문", [_mention(400, "대상")]))

    assert kept == []


def test_filter_returns_the_judgement_of_every_candidate_surface():
    async def judge(title, text, candidates):
        return _verdict(
            ("삼성SDI", "company"), ("대상", "not_company"), ("입력에 없는 이름", "company")
        )

    kept, judgements = asyncio.run(
        EntityFilter(judge).filter(
            "제목", "본문", [_mention(300, "삼성SDI"), _mention(400, "대상")]
        )
    )

    assert kept == [_mention(300, "삼성SDI")]
    assert [(j.entity, j.role) for j in judgements] == [
        ("삼성SDI", "company"),
        ("대상", "not_company"),
    ]


def test_filter_skips_the_judge_without_candidates():
    async def judge(title, text, candidates):
        raise AssertionError("호출되면 안 된다")

    assert asyncio.run(_kept(EntityFilter(judge), "제목", "본문", [])) == []


def test_filter_raises_when_the_judge_fails():
    """jev 실패는 삼키지 않는다 — job 이 기사를 미처리로 남겨 다음 런이 다시 시도한다."""

    async def judge(title, text, candidates):
        raise RuntimeError("jev down")

    with pytest.raises(RuntimeError, match="jev down"):
        asyncio.run(_kept(EntityFilter(judge), "제목", "본문", [_mention(300, "삼성SDI")]))


def test_token_rule_passes_name_alone_or_with_particles():
    sentences = [
        "엘앤에프는 삼성SDI와 계약했다.",
        "SK그룹에서 SK에코플랜트가 매각한다.",
        "강남제비스코와는 협력한다.",
    ]
    assert token_is_name("삼성SDI", tokens_with("삼성SDI", sentences))
    assert token_is_name("SK", tokens_with("SK", sentences))
    assert token_is_name("강남제비스코", tokens_with("강남제비스코", sentences))


def test_token_rule_drops_fragments_of_longer_words():
    cases = {
        "SK": "SK하이닉스는 이날 SK실트론과 함께 올랐다.",
        "디오": "디오션자산운용의 펀드가 참여했다.",
        "레이": "인플레이션 감축법을 고려한다.",
        "비자": "소비자가 늘었다.",
        "에스엠": "에스엠엔터테인먼트 등 콘텐츠 계열사",
    }
    for surface, sentence in cases.items():
        assert not token_is_name(surface, tokens_with(surface, [sentence])), surface


def test_token_rule_handles_surfaces_with_spaces_and_list_separators():
    assert tokens_with("YG PLUS", ["YG PLUS는 이날 공시했다. (YG PLUS) 관계자"]) == [
        "YG PLUS는",
        "YG PLUS",
    ]
    assert tokens_with("LG이노텍", ["엔비디아 본사를 방문한 LG전자·LG씨엔에스·LG이노텍 3사"]) == [
        "LG이노텍"
    ]
    assert tokens_with("포스코퓨처엠", ["포스코퓨처엠(2.1%) 등이 올랐다."]) == ["포스코퓨처엠"]


def test_build_state_sends_candidate_sentences_and_drops_fragments():
    text = (
        "엘앤에프는 삼성SDI와 하이니켈 양극재 공급 계약을 체결했다고 5일 공시했다.\n"
        "계약 규모는 7억9000만 달러(한화 약 1조2200억원)다.\n"
        "이날 SK하이닉스는 2% 올랐다.\n"
        "넷째 문단."
    )
    state, dropped = build_state(
        "엘앤에프, 공급 계약",
        text,
        [{"name": n, "surface": n} for n in ("삼성SDI", "한화", "SK")],
    )

    assert dropped == ["SK"]
    assert list(state) == ["candidates"]
    assert [(c["name"], c["surface"]) for c in state["candidates"]] == [
        ("삼성SDI", "삼성SDI"),
        ("한화", "한화"),
    ]
    assert state["candidates"][0]["sentences"] == [
        "엘앤에프는 삼성SDI와 하이니켈 양극재 공급 계약을 체결했다고 5일 공시했다."
    ]
    assert state["candidates"][1]["sentences"] == [
        "계약 규모는 7억9000만 달러(한화 약 1조2200억원)다."
    ]


def test_build_state_reads_the_headline_as_the_first_sentence():
    state, dropped = build_state(
        "두산밥캣·현대차, SK하이닉스와 협약",
        "두산밥캣이 협약을 맺었다.\n본문에는 그 이름이 없다.",
        [{"name": n, "surface": n} for n in ("현대차", "SK")],
    )

    assert dropped == ["SK"]
    assert state["candidates"] == [
        {"name": "현대차", "surface": "현대차", "sentences": ["두산밥캣·현대차, SK하이닉스와 협약"]}
    ]


class _Noul:
    def __init__(self, p):
        self.noul = p


def test_decide_keeps_a_company_at_or_above_the_threshold():
    role, scores = decide({"c0_is_company": _Noul(THRESHOLDS["company_min"])}, 0)
    assert role == "company"
    assert scores == {"is_company": THRESHOLDS["company_min"]}


def test_decide_reports_not_company_below_the_threshold():
    role, scores = decide({"c0_is_company": _Noul(THRESHOLDS["company_min"] - 0.01)}, 0)
    assert role == "not_company"
    assert scores == {"is_company": THRESHOLDS["company_min"] - 0.01}


def test_questions_ask_is_company_once_per_candidate():
    built = questions.build_questions(3)
    assert list(built) == [f"c{i}_is_company" for i in range(3)]
    asked = built["c2_is_company"].model_dump(mode="json")
    assert "`candidates[2].sentences`" in asked["instructions"]["question"]
    assert "`candidates[2].surface`" in asked["instructions"]["question"]
    assert "`candidates[2].name`" in asked["instructions"]["question"]


def test_judgement_roles_are_company_and_not_company():
    schema_roles = set(EntityJudgement.model_json_schema()["properties"]["role"]["enum"])
    assert schema_roles == {"company", "not_company"}


def test_is_company_criteria_keep_the_boundary_rules():
    assert "group label or unlisted affiliate" in questions.IS_COMPANY_TRUE
    assert "won currency notation" in questions.IS_COMPANY_FALSE
    assert "page boilerplate" in questions.IS_COMPANY_FALSE


class _FakeClient:
    """만든 루프에 묶인 클라이언트 흉내. 다른 루프에서 부르면 실제 SDK 처럼 루프가 닫혔다고 한다."""

    def __init__(self, drop: set[str]):
        self.loop = asyncio.get_running_loop()
        self.drop = drop
        self.closed = False

    async def system_one(self, state, questions):
        if asyncio.get_running_loop() is not self.loop:
            raise RuntimeError("Event loop is closed")
        answers = {}
        for key in questions:
            if key in self.drop:
                continue
            answers[key] = _Noul(0.9)
        return SimpleNamespace(answers=answers)

    async def aclose(self):
        self.closed = True


@pytest.fixture
def fake_jev(monkeypatch):
    from pipelines.common.clients import jev

    created: list[_FakeClient] = []
    drop: set[str] = set()

    def factory():
        client = _FakeClient(drop)
        created.append(client)
        return client

    monkeypatch.setattr(jev, "async_client", factory)
    return created, drop


async def _filter_once(entity_filter: EntityFilter) -> list[Mention]:
    try:
        return await _kept(
            entity_filter,
            "엘앤에프, 양극재 공급",
            "엘앤에프가 삼성SDI에 공급한다.",
            [_mention(300, "삼성SDI")],
        )
    finally:
        await entity_filter.aclose()


def test_production_judge_survives_a_second_asyncio_run(fake_jev):
    created, _ = fake_jev
    entity_filter = EntityFilter()

    for _ in range(2):
        assert asyncio.run(_filter_once(entity_filter)) == [_mention(300, "삼성SDI")]

    assert len(created) == 2 and all(client.closed for client in created)


def test_filter_without_candidates_does_not_open_a_jev_client(fake_jev):
    created, _ = fake_jev

    async def run() -> list[Mention]:
        entity_filter = EntityFilter()
        try:
            return await _kept(entity_filter, "제목", "본문", [])
        finally:
            await entity_filter.aclose()

    assert asyncio.run(run()) == [] and created == []


def test_production_judge_names_missing_answers(fake_jev):
    _, drop = fake_jev
    drop.add("c0_is_company")

    with pytest.raises(RuntimeError, match="답이 없다.*c0_is_company"):
        asyncio.run(_filter_once(EntityFilter()))
