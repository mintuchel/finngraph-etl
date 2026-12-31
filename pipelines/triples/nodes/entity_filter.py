"""엔티티 필터 — 제목·본문에서 사전에 걸린 표기 중 실제로 그 상장사를 가리키는 것만 남긴다 (jev).

삼중항 워크플로의 2번째 단계다: entity_extractor(사전 매치) → entity_filter → triple_extractor.
후보는 사전에 걸린 종목 전부다 — 제목 종목도 판정한다. 필터는 제목과 본문만 받고, 수집 단계가
기사에 연결한 종목(news_stocks)은 보지 않는다. 그래서 뉴스·평가가 같은 입력으로 돈다.
후보 표기마다 질문 하나를 묻는다(prompts.entity_filter):

- `is_company`: 그 표기가 이 상장사를 가리키는가 (동명 일반어·원화 표기·보일러플레이트를 거른다)

기사에서 맡은 역할(당사자·배경·나열)로는 거르지 않는다 — 회사가 맞으면 전부 삼중항 추출로 넘기고,
관계가 있는지는 추출 LLM 이 정한다.

긴 단어의 일부일 뿐인 표기(SK하이닉스의 SK)는 jev 에 묻기 전에 어절 규칙으로 버린다. 통과는 종목
단위다: 한 표기라도 company 면 그 종목의 표기 전부가 엔티티가 된다. jev 호출이 실패하면 예외를
그대로 올린다 — job 이 문서를 미처리로 남겨 다음 런이 다시 시도한다.
"""

from __future__ import annotations

import re
from collections import Counter
from collections.abc import Awaitable, Callable
from typing import Any, Literal

from pydantic import BaseModel, Field

from pipelines.common.clients import jev
from pipelines.common.clients.sdk_errors import reraise_non_retryable
from pipelines.common.config import get_settings
from pipelines.common.logging import get_logger
from pipelines.triples.models import Mention
from pipelines.triples.prompts.entity_filter import build_questions

logger = get_logger(__name__)

Role = Literal["company", "not_company"]

KEPT_ROLES = frozenset({"company"})

THRESHOLDS = {
    "company_min": get_settings().entity_company_min,
}

SENTENCES_PER_CANDIDATE = 6


class EntityJudgement(BaseModel):
    """후보 표기 하나의 판정. `scores` 는 jev 원시 확률(평가·임계값 조정용). 코드 토큰 규칙으로
    버린 후보는 비어 있다."""

    entity: str
    role: Role
    scores: dict[str, float] = Field(default_factory=dict)


class EntityJudgementList(BaseModel):
    """후보 표기마다 판정 하나."""

    judgements: list[EntityJudgement]


Judge = Callable[[str, str, list[dict[str, str]]], Awaitable[EntityJudgementList]]


def kept_stock_ids(candidates: list[Mention], judgements: list[EntityJudgement]) -> set[int]:
    """판정을 종목으로 되돌린다 — 표기 하나라도 KEPT_ROLES 인 종목의 id.

    판정이 빠진 표기는 버린다. 입력에 없는 이름은 무시한다. 같은 표기의 판정이 여러 번이면 첫
    판정이 이긴다.
    """
    keep_by_surface: dict[str, bool] = {}
    for judgement in judgements:
        keep_by_surface.setdefault(judgement.entity.strip(), judgement.role in KEPT_ROLES)
    return {c.stock_id for c in candidates if keep_by_surface.get(c.text.strip(), False)}


_SENTENCE_SPLIT = re.compile(r"(?<=[.!?])\s+|\n+")

_TOKEN_BOUNDARY = set(" \t\n\r·,()[]<>'\"“”‘’/")
_TOKEN_STRIP = ".!?…:;"

_NAME_SUFFIXES = (
    "그룹주", "그룹", "계열사", "측", "우",
    "에서는", "으로는", "으로서", "으로써", "이라고",
    "에서", "에게", "에는", "에도", "와의", "과의", "로는", "로서", "로써",
    "부터", "까지", "보다", "처럼", "이라", "라고", "이나", "이며", "이고", "으로",
    "는", "은", "이", "가", "을", "를", "와", "과", "의", "에", "도", "로",
    "등", "만", "라", "나", "며", "고",
)  # fmt: skip


def split_sentences(text: str) -> list[str]:
    return [s.strip() for s in _SENTENCE_SPLIT.split(text) if s.strip()]


def sentences_with(surface: str, sentences: list[str]) -> list[str]:
    """표기가 든 문장을 등장 순서대로 최대 SENTENCES_PER_CANDIDATE 개."""
    return [s for s in sentences if surface in s][:SENTENCES_PER_CANDIDATE]


def tokens_with(surface: str, sentences: list[str]) -> list[str]:
    """표기를 품은 어절을 등장 순서대로, 중복 없이. 조사까지 붙은 그대로 둔다("삼성SDI와").

    표기 자체에 공백이 있을 수 있어("YG PLUS", "LS ELECTRIC") 어절을 공백으로 자르지 않고,
    표기의 등장 위치에서 양쪽으로 경계 문자까지 넓힌다."""
    seen: dict[str, None] = {}
    for sentence in sentences:
        start = sentence.find(surface)
        while start != -1:
            left = start
            while left > 0 and sentence[left - 1] not in _TOKEN_BOUNDARY:
                left -= 1
            right = start + len(surface)
            while right < len(sentence) and sentence[right] not in _TOKEN_BOUNDARY:
                right += 1
            token = sentence[left:right].strip(_TOKEN_STRIP)
            if surface in token:
                seen.setdefault(token, None)
            start = sentence.find(surface, start + 1)
    return list(seen)


def _only_suffixes(rest: str) -> bool:
    if not rest:
        return True
    return any(rest.startswith(s) and _only_suffixes(rest[len(s) :]) for s in _NAME_SUFFIXES)


def token_is_name(surface: str, tokens: list[str]) -> bool:
    """어절 중 하나라도 "표기" 또는 "표기 + 조사·접미"면 True. 전부 다른 긴 단어의 일부면 False.

    'SK하이닉스는'·'디오션자산운용의'·'인플레이션' 은 False, '삼성SDI와'·'SK그룹에서'·
    '강남제비스코와는' 은 True. 표기 앞에 글자가 붙은 어절('소비자' 의 비자)도 False."""
    return any(t.startswith(surface) and _only_suffixes(t[len(surface) :]) for t in tokens)


def build_state(
    title: str, text: str, candidates: list[dict[str, str]]
) -> tuple[dict[str, Any], list[str]]:
    """기사 하나의 jev state 와, 토큰 규칙으로 먼저 버린 표기 목록. 순수 함수.

    제목을 첫 문장으로 두고 훑는다 — 후보에는 제목에만 나온 기업도 있다.
    state.candidates 에는 토큰 규칙을 통과한 후보만 든다(등장 순서 유지). name 은 사전 표준명,
    surface 는 제목·본문 표기 — 둘이 다를 수 있다('HD현대重' / 'HD현대중공업')."""
    sentences = [title, *split_sentences(text)] if title else split_sentences(text)
    kept: list[dict[str, Any]] = []
    dropped: list[str] = []
    for candidate in candidates:
        surface = candidate["surface"]
        found = sentences_with(surface, sentences)
        if token_is_name(surface, tokens_with(surface, found)):
            kept.append({"name": candidate["name"], "surface": surface, "sentences": found})
        else:
            dropped.append(surface)
    return {"candidates": kept}, dropped


def decide(answers: dict[str, Any], i: int) -> tuple[Role, dict[str, float]]:
    """후보 i 의 판정과 원시 확률. 판정은 THRESHOLDS 로 정한다."""
    is_company = answers[f"c{i}_is_company"].noul
    role: Role = "company" if is_company >= THRESHOLDS["company_min"] else "not_company"
    return role, {"is_company": is_company}


class EntityJudge:
    """jev 호출. 클라이언트는 이벤트 루프 안에서 처음 부를 때 만들고 런이 끝나면 aclose 로 닫는다
    — asyncio.run 마다 루프가 새로 생기므로 루프에 묶인 커넥션을 넘겨 쓰지 않는다."""

    def __init__(self):
        self._client = None

    def _get_client(self):
        if self._client is None:
            self._client = jev.async_client()
        return self._client

    async def aclose(self) -> None:
        client, self._client = self._client, None
        if client is not None:
            await client.aclose()

    async def __call__(
        self, title: str, text: str, candidates: list[dict[str, str]]
    ) -> EntityJudgementList:
        state, dropped = build_state(title, text, candidates)
        judgements = [EntityJudgement(entity=surface, role="not_company") for surface in dropped]
        if state["candidates"]:
            questions = build_questions(len(state["candidates"]))
            with reraise_non_retryable():
                response = await self._get_client().system_one(state, questions)
            jev.check_answers(questions, response.answers)
            for i, candidate in enumerate(state["candidates"]):
                role, scores = decide(response.answers, i)
                judgements.append(
                    EntityJudgement(entity=candidate["surface"], role=role, scores=scores)
                )
        return EntityJudgementList(judgements=judgements)


class EntityFilter:
    """워크플로 노드가 쓰는 필터. judge 를 안 주면 jev(EntityJudge)를 쓴다 — 테스트는 가짜 judge 를
    넘긴다. 후보가 없으면 judge 를 부르지 않으므로, 필터를 거치지 않는 런은 jev 클라이언트를 만들지
    않는다."""

    def __init__(self, judge: Judge | None = None):
        self._judge: Judge = judge if judge is not None else EntityJudge()

    async def aclose(self) -> None:
        await jev.aclose_judge(self._judge)

    async def filter(
        self, title: str, text: str, candidates: list[Mention]
    ) -> tuple[list[Mention], list[EntityJudgement]]:
        """(실제 회사로 판정된 종목의 표기 — 등장 순서, 표기별 판정). 판정은 평가가 정답과 견준다.
        jev 실패는 예외로 올라간다."""
        if not candidates:
            return [], []
        verdict = await self._judge(
            title, text, [{"name": c.name, "surface": c.text} for c in candidates]
        )
        surfaces = {c.text for c in candidates}
        judgements = [j for j in verdict.judgements if j.entity.strip() in surfaces]
        roles = Counter(j.role for j in judgements)
        kept = kept_stock_ids(candidates, verdict.judgements)
        logger.debug(
            "[entity_filter] 후보 %d → 남긴 종목 %d, 판정 %s",
            len(candidates),
            len(kept),
            dict(roles),
        )
        return [c for c in candidates if c.stock_id in kept], judgements
