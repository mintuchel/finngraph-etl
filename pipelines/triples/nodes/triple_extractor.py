from __future__ import annotations

from pipelines.common.clients.sdk_errors import reraise_non_retryable
from pipelines.triples.models import (
    CandidateTriple,
    Entity,
    RawTriple,
    RawTripleList,
)
from pipelines.triples.ontology.predicate_dict import PREDICATE_DICT, REGISTERED_PREDICATES
from pipelines.triples.prompts.triple_extraction import PROMPT
from pipelines.triples.utils.text import is_standalone_mention, normalize_whitespace


def _product_item_slot(predicate: str) -> dict | None:
    """Return the item argument spec when the predicate declares a product slot.

    Slot kind is derived from the ontology rather than hardcoded, so adding a predicate
    with an item argument later needs no change here.
    """
    entry = PREDICATE_DICT.get(predicate)
    if entry is None:
        return None
    arguments = list(entry["arguments"].values())
    if len(arguments) < 3:
        return None
    item_argument = arguments[2]
    return item_argument if item_argument["types"] == ["PRODUCT"] else None


def build_candidate_triples(
    raw_frames: list[RawTriple],
    entities: list[Entity],
    text: str,
) -> list[CandidateTriple]:
    """
    Validate raw LLM output and assemble grounded relation candidates

    Pure function, kept apart from the LLM call so it can be unit tested without an API key
    """

    entity_by_text = {entity.text.strip(): entity for entity in entities}
    normalized_text = normalize_whitespace(text)

    frames: list[CandidateTriple] = []
    for raw_frame in raw_frames:
        if raw_frame.predicate not in REGISTERED_PREDICATES:
            continue

        subject_text = raw_frame.subject.strip()
        object_text = raw_frame.object.strip()
        if subject_text not in entity_by_text or object_text not in entity_by_text:
            continue

        item: str | None = None
        item_slot = _product_item_slot(raw_frame.predicate)
        if item_slot is not None:
            item_text = (raw_frame.item or "").strip()
            if item_text and normalize_whitespace(item_text) in normalized_text:
                item = item_text
            if item_slot["required"] and item is None:
                continue

        source_sentence = raw_frame.source_sentence.strip()
        if not source_sentence or normalize_whitespace(source_sentence) not in normalized_text:
            continue

        if not is_standalone_mention(source_sentence, subject_text) or not is_standalone_mention(
            source_sentence, object_text
        ):
            continue

        clause = raw_frame.clause.strip()

        frames.append(
            CandidateTriple(
                predicate=raw_frame.predicate,
                subject=entity_by_text[subject_text],
                object=entity_by_text[object_text],
                item=item,
                source_sentence=source_sentence,
                clause=clause,
            )
        )

    seen: set[str] = set()
    deduped: list[CandidateTriple] = []
    for frame in frames:
        key = frame.model_dump_json()
        if key in seen:
            continue
        seen.add(key)
        deduped.append(frame)

    return deduped


class TripleExtractor:
    def __init__(self):
        from pipelines.common.clients.llm import chat_model

        self._chain = PROMPT | chat_model("triples").with_structured_output(
            schema=RawTripleList, method="json_schema"
        )

    async def extract(
        self,
        text: str,
        entities: list[Entity],
    ) -> list[CandidateTriple]:
        """
        Extract relation candidates from the article
        """
        entities_str = "\n".join(f"- {entity.text}" for entity in entities)

        invoke_input = {
            "text": text,
            "entities": entities_str,
        }

        with reraise_non_retryable():
            result = await self._chain.ainvoke(invoke_input)
        return build_candidate_triples(result.frames, entities, text)
