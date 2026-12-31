"""삼중항 추출 워크플로 — 문서의 제목·본문에서 종목 간 관계를 뽑는 세 단계.

    entity_extractor → entity_filter → triple_extractor → triple_evaluator → triplet_builder
    └────── filter_entities ───────┘   └ extract_candidates ┘   └──── evaluate_candidates ────┘

외부 호출 하나가 단계 하나다 — jev, LLM 1단, LLM 2단. 뉴스 job 은 단계마다 task 하나로 부르고 결과를
DB 에 남겨 다음 task 에 넘긴다. `extract_document` 는 같은 세 단계를 메모리에서 이어 부른다(평가용).
엔티티는 제목·본문에서 직접 찾고 거른다. 출처마다 다른 전처리와 적재는 job 몫이다.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from pipelines.stocks.matcher import StockMatcher
from pipelines.triples.models import CandidateTriple, Entity, EvaluatedTriple, Mention, Triplet
from pipelines.triples.nodes.entity_extractor import extract_mentions, to_entities
from pipelines.triples.nodes.entity_filter import EntityFilter, EntityJudgement
from pipelines.triples.nodes.triple_evaluator import TripleEvaluator
from pipelines.triples.nodes.triple_extractor import TripleExtractor
from pipelines.triples.nodes.triplet_builder import TripletBuilder
from pipelines.triples.rows import triple_row

MIN_STOCKS = 2


def triplet_rows(triplets: list[Triplet]) -> list[dict]:
    """워크플로가 낸 삼중항을 원장 공통 행으로 바꾼다. 출처별 job·평가가 같이 쓴다.

    미등록 술어는 버리고, 같은 문서 안에서 여러 문장이 같은 (주체, 술어, 객체)로 수렴하면
    첫 것만 남긴다. 대칭 술어는 triple_row 가 stock_id 순으로 정렬하므로 양방향이 한 키로 접힌다.
    """
    rows: list[dict] = []
    seen: set[tuple] = set()
    for triplet in triplets:
        row = triple_row(triplet)
        if row is None:
            continue
        key = (row["subject_stock_id"], row["relation"], row["object_stock_id"])
        if key in seen:
            continue
        seen.add(key)
        rows.append(row)
    return rows


def join_article(title: str, body: str) -> str:
    """제목과 본문을 한 텍스트로. 제목에만 나온 종목도 엔티티가 되고, 제목 문장도 근거 문장이
    될 수 있다. 제목이 비면 본문만이다."""
    title = (title or "").strip()
    return f"{title}\n{body}" if title else body


def has_enough_stocks(entities: list[Entity] | list[Mention]) -> bool:
    return len({entity.stock_id for entity in entities}) >= MIN_STOCKS


@dataclass
class EntityResult:
    """filter_entities 의 결과. `entities` 가 다음 단계로 넘어가고, 나머지는 평가·디버깅용이다."""

    mentions: list[Mention]
    judgements: list[EntityJudgement] = field(default_factory=list)
    entities: list[Entity] = field(default_factory=list)


@dataclass
class DocumentResult:
    """extract_document 의 결과 — 단계별 산출물. 중간에 끝난 문서는 뒤 단계의 목록이 비어 있다."""

    found: EntityResult
    candidates: list[CandidateTriple] = field(default_factory=list)
    evaluated: list[EvaluatedTriple] = field(default_factory=list)
    triplets: list[Triplet] = field(default_factory=list)


async def filter_entities(
    entity_filter: EntityFilter,
    title: str,
    body: str,
    stock_matcher: StockMatcher | None = None,
) -> EntityResult:
    """제목·본문에서 종목 사전에 걸린 표기를 전부 찾고(LLM 없음), 실제로 그 상장사를 가리키는
    종목만 엔티티로 남긴다(jev). 사전에 걸린 종목이 2개 미만이면 jev 를 부르지 않는다."""
    mentions = extract_mentions(join_article(title, body), stock_matcher)
    if not has_enough_stocks(mentions):
        return EntityResult(mentions=mentions)

    companies, judgements = await entity_filter.filter(title or "", body, mentions)
    kept = {mention.stock_id for mention in companies}
    entities = to_entities(m for m in mentions if m.stock_id in kept)
    return EntityResult(mentions=mentions, judgements=judgements, entities=entities)


async def extract_candidates(
    extractor: TripleExtractor, title: str, body: str, entities: list[Entity]
) -> list[CandidateTriple]:
    """1단 — 온톨로지 기준으로 후보 삼중항을 뽑는다 (LLM)"""
    return await extractor.extract(join_article(title, body), entities)


async def evaluate_candidates(
    evaluator: TripleEvaluator, title: str, body: str, candidates: list[CandidateTriple]
) -> tuple[list[EvaluatedTriple], list[Triplet]]:
    """2단 — 후보마다 성립 여부를 검증하고 evidence·tense 를 단다 (LLM). 3단 — Triplet 변환,
    자기참조·중복 제거. (검증을 통과한 후보, 삼중항)"""
    evaluated, _ = await evaluator.evaluate(join_article(title, body), candidates)
    return evaluated, TripletBuilder().build(evaluated)


async def extract_document(
    title: str,
    body: str,
    *,
    entity_filter: EntityFilter,
    extractor: TripleExtractor,
    evaluator: TripleEvaluator,
    stock_matcher: StockMatcher | None = None,
) -> DocumentResult:
    """문서 하나를 세 단계 모두 이어서 돌린다. 종목이 2개 미만이면 triplets 없이 끝난다."""
    found = await filter_entities(entity_filter, title, body, stock_matcher)
    if not has_enough_stocks(found.entities):
        return DocumentResult(found=found)

    candidates = await extract_candidates(extractor, title, body, found.entities)
    evaluated, triplets = await evaluate_candidates(evaluator, title, body, candidates)
    return DocumentResult(
        found=found, candidates=candidates, evaluated=evaluated, triplets=triplets
    )
