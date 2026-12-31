from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, Field

Tense = Literal[
    "past_or_present_fact",
    "future_or_planned",
    "modal_possibility",
]


class Entity(BaseModel):
    """An anchor-slot value: a listed stock that matched the entity dictionary.

    The article is never rewritten, so the LLM stages work on `text` exactly as the article
    spells it. `stock_id` is only used once a triplet leaves the workflow, as the ledger's stock id.
    """

    text: str = Field(description="본문에 적힌 그대로의 종목 표기 (사전 surface form)")
    stock_id: int = Field(description="stocks.id — 삼중항 원장의 종목 id")


class Mention(Entity):
    """A dictionary hit in the article, before the entity filter decides whether it names the company.

    `name` is what the filter shows the judge next to the surface form; it is dropped once the
    mention becomes an Entity.
    """

    name: str = Field(description="사전 표준명 (stocks.name, 괄호 묶음 제거)")


class RawTriple(BaseModel):
    """
    This is a model to prevent hallucination when creating labels by model itself,
    not refering to NER results.
    The field declaration is intended, just to make model go through CoT when giving out the model
        source sentence first, then triples, finally predicate
    """

    source_sentence: str = Field(
        description=(
            "The sentence from the original text that expresses this relationship, "
            "copied VERBATIM — character-for-character, no paraphrasing, no omission. "
            "This is the evidence for the frame."
        )
    )
    clause: str = Field(
        description=(
            "The source_sentence rewritten as a short standalone clause that directly matches "
            "the chosen predicate's direction: resolve pronouns to their referent entity, "
            "restate counterparty phrasing in the predicate's direction "
            "(e.g. 'A buys X from B' becomes 'B supplies X to A'), "
            "and keep only the single relationship this frame expresses."
        )
    )
    predicate: str = Field(
        description="Must be strictly selected from the registered_predicates list."
    )
    subject: str = Field(description="Must exactly match an entity from the provided NER results.")
    object: str = Field(description="Must exactly match an entity from the provided NER results.")
    item: str | None = Field(
        default=None,
        description=(
            "The full noun phrase naming the specific supplied product/material/service, "
            "copied verbatim from the article with its modifiers (e.g. '하이니켈 양극재', "
            "'메탈 플레이트 내 레이저 에칭') — never a clause, never a bare category noun "
            "like '장비'. Not constrained by the NER entity list. "
            "Leave null if the predicate has no item argument, or if the text does not name "
            "a specific item and the item argument is marked [optional]."
        ),
    )


class RawTripleList(BaseModel):
    frames: list[RawTriple] = Field(
        description=(
            "List of extracted frames, each containing source_sentence, clause, subject, "
            "predicate, object, and (if applicable) item. "
            "One frame per relationship; a single sentence may yield multiple frames, "
            "each repeating the same source_sentence."
        )
    )


class CandidateTriple(BaseModel):
    subject: Entity = Field(
        description="Must exactly match an entity from the provided NER results."
    )
    object: Entity = Field(
        description="Must exactly match an entity from the provided NER results."
    )
    item: str | None = Field(
        default=None,
        description=(
            "Free-text product phrase copied verbatim from the article. Only set for "
            "predicates with a third 'item' argument in PREDICATE_DICT."
        ),
    )
    predicate: str = Field(
        description="Must be strictly selected from the registered_predicates list."
    )

    source_sentence: str = Field(
        description="The verbatim sentence from the source text that expresses this relationship.",
    )

    clause: str = Field(
        description=(
            "The relationship restated as a single clause matching the predicate's direction."
        ),
    )


class RawEvaluation(BaseModel):
    frame_index: int = Field(
        description="The 0-based index of the frame being evaluated, copied from the input list."
    )
    subject: str = Field(description="Copy the subject of the input frame back EXACTLY as given.")
    predicate: str = Field(
        description="Copy the predicate of the input frame back EXACTLY as given."
    )
    object: str = Field(description="Copy the object of the input frame back EXACTLY as given.")
    reason: str = Field(
        description=(
            "One short Korean sentence weighing the candidate against the article: who the "
            "actual parties are, which direction the text states, and whether the predicate fits. "
            "Written BEFORE the verdict."
        )
    )
    supported: bool = Field(
        description=(
            "true only if the article actually states this relation between these two parties, "
            "in this direction, matching the predicate's definition. false if the parties are "
            "wrong (a parent named for its affiliate), the direction is reversed, the predicate "
            "does not fit, or the two companies are merely co-mentioned. A relation the article "
            "explicitly denies or terminates still counts as stated (true)."
        )
    )
    evidence: str | None = Field(
        default=None,
        description=(
            "Only when supported: a single self-contained Korean sentence that a reader can "
            "understand on its own — resolve pronouns to entity names, restore the omitted "
            "subject, and pull in the time, condition, and attribution stated elsewhere in the "
            "article. Never add facts not in the text. null when not supported."
        ),
    )
    tense: Tense | None = Field(
        default=None,
        description=(
            "Only when supported: past_or_present_fact, future_or_planned, or "
            "modal_possibility. null when not supported."
        ),
    )


class RawEvaluationList(BaseModel):
    evaluations: list[RawEvaluation] = Field(
        description="One evaluation per input frame, in the same order as the input list."
    )


class EvaluatedTriple(CandidateTriple):
    evidence: str = Field(
        description=(
            "A self-contained Korean sentence describing the relationship with restored context."
        ),
    )
    tense: Tense = Field(description="past_or_present_fact / future_or_planned / modal_possibility")


class Triplet(BaseModel):
    subject: Entity = Field(description="주체")
    predicate: str = Field(description="술어 원형")
    object: Entity = Field(description="객체")
    item: str | None = Field(
        default=None, description="원문 품목 구 (3rd Argument가 필수적인 술어에서만 채워짐)"
    )
    source_sentence: str = Field(description="관계의 근거가 된 원문 문장 (provenance)")
    evidence: str = Field(description="맥락이 복원된 자립적 근거 문장 (UI 노출용)")
    tense: Tense = Field(description="past_or_present_fact / future_or_planned / modal_possibility")
