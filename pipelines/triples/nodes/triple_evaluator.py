from __future__ import annotations

from pipelines.common.clients.sdk_errors import reraise_non_retryable
from pipelines.common.logging import get_logger
from pipelines.triples.models import (
    CandidateTriple,
    EvaluatedTriple,
    RawEvaluation,
    RawEvaluationList,
)
from pipelines.triples.prompts.triple_evaluation import PROMPT
from pipelines.triples.utils.text import normalize_whitespace

logger = get_logger(__name__)

_MAX_EVIDENCE_LENGTH = 200


def format_candidates(candidates: list[CandidateTriple]) -> str:
    """
    Format candidate triples as the numbered text block for the prompt.
    The [n] prefix serves as the frame index for LLM echo validation.
    """

    lines: list[str] = []
    for index, candidate in enumerate(candidates):
        item_text = candidate.item if candidate.item is not None else "없음"
        lines.append(
            f"[{index}] subject={candidate.subject.text} | predicate={candidate.predicate} "
            f"| object={candidate.object.text} | item={item_text}"
        )
        lines.append(f"    source_sentence: {candidate.source_sentence}")
        lines.append(f"    clause: {candidate.clause}")
    return "\n".join(lines)


def _is_grounded(evidence: str, candidate: CandidateTriple) -> bool:
    """
    Verify if the generated evidence grounds the candidate frame.
    Checks surface-form inclusion of subject/object/item within the maximum length limit.
    """

    if not evidence or len(evidence) > _MAX_EVIDENCE_LENGTH:
        return False

    required = [candidate.subject.text, candidate.object.text]
    if candidate.item is not None:
        required.append(candidate.item)

    normalized_evidence = normalize_whitespace(evidence)
    return all(normalize_whitespace(term) in normalized_evidence for term in required)


def merge_evaluations(
    candidates: list[CandidateTriple],
    evaluations: list[RawEvaluation],
) -> tuple[list[EvaluatedTriple], dict[str, int]]:
    """
    Merge evaluations into their candidates, keeping only frames the model judged supported
    and that line up with the input.

    A missing or misaligned evaluation drops the frame rather than filling a default: a
    default would turn an unverified relation into a stored edge, which costs far more
    than losing one relation.
    """

    evaluation_by_index: dict[int, RawEvaluation] = {}
    for evaluation in evaluations:
        if evaluation.frame_index in evaluation_by_index:
            continue
        evaluation_by_index[evaluation.frame_index] = evaluation

    frames: list[EvaluatedTriple] = []
    dropped_mismatch = 0
    dropped_unsupported = 0
    dropped_grounding = 0

    for index, candidate in enumerate(candidates):
        evaluation = evaluation_by_index.get(index)

        if evaluation is None:
            dropped_mismatch += 1
            continue

        if (
            evaluation.subject.strip() != candidate.subject.text
            or evaluation.predicate.strip() != candidate.predicate
            or evaluation.object.strip() != candidate.object.text
        ):
            dropped_mismatch += 1
            continue

        evidence = (evaluation.evidence or "").strip()
        if not evaluation.supported or not evidence or evaluation.tense is None:
            dropped_unsupported += 1
            logger.debug(
                "[triple_evaluator] unsupported [%d] %s -%s-> %s: %s",
                index,
                candidate.subject.text,
                candidate.predicate,
                candidate.object.text,
                evaluation.reason,
            )
            continue

        if not _is_grounded(evidence, candidate):
            dropped_grounding += 1
            continue

        frames.append(
            EvaluatedTriple(
                subject=candidate.subject,
                object=candidate.object,
                item=candidate.item,
                predicate=candidate.predicate,
                source_sentence=candidate.source_sentence,
                clause=candidate.clause,
                evidence=evidence,
                tense=evaluation.tense,
            )
        )

    stats = {
        "dropped_evaluation_mismatch": dropped_mismatch,
        "dropped_unsupported": dropped_unsupported,
        "dropped_evidence_grounding": dropped_grounding,
    }
    return frames, stats


_EMPTY_STATS = {
    "dropped_evaluation_mismatch": 0,
    "dropped_unsupported": 0,
    "dropped_evidence_grounding": 0,
}


class TripleEvaluator:
    def __init__(self):
        from pipelines.common.clients.llm import chat_model

        self._chain = PROMPT | chat_model("triples").with_structured_output(
            schema=RawEvaluationList, method="json_schema"
        )

    async def evaluate(
        self,
        text: str,
        candidates: list[CandidateTriple],
    ) -> tuple[list[EvaluatedTriple], dict[str, int]]:
        """
        Verify every candidate against the article and annotate the supported ones
        """

        if not candidates:
            return [], dict(_EMPTY_STATS)

        invoke_input = {
            "text": text,
            "frames": format_candidates(candidates),
        }

        with reraise_non_retryable():
            result = await self._chain.ainvoke(invoke_input)
        return merge_evaluations(candidates, result.evaluations)
