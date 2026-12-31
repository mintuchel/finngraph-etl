from __future__ import annotations

from typing import get_args

from pipelines.triples.models import EvaluatedTriple, Tense, Triplet
from pipelines.triples.ontology.predicate_dict import PREDICATE_DICT


class TripletBuilder:
    """3단 — 검증을 통과한 후보를 Triplet 으로 바꾸고 자기참조·중복을 거른다.

    술어가 등록돼 있는지는 1단(build_candidate_triples)이 걸렀고 2단 echo 검증이 그 술어를
    그대로 돌려줬으므로 여기서 다시 보지 않는다. 관계 성립 여부는 2단이 판정했다.
    """

    def build(self, frames: list[EvaluatedTriple]) -> list[Triplet]:
        triples: list[Triplet] = []
        seen: set[str] = set()
        for frame in frames:
            if _violates_irreflexivity(frame):
                continue
            triple = Triplet(
                subject=frame.subject,
                predicate=frame.predicate,
                object=frame.object,
                item=frame.item,
                source_sentence=frame.source_sentence,
                evidence=frame.evidence,
                tense=frame.tense,
            )
            key = triple.model_dump_json()
            if key in seen:
                continue
            seen.add(key)
            triples.append(triple)
        return triples

    def stats(self, frames: list[EvaluatedTriple], triplets: list[Triplet]) -> dict:
        """Per-stage counts for logging and evaluation. `triplets` is build(frames)'s result."""
        tense_counts: dict[str, int] = {tense: 0 for tense in get_args(Tense)}
        for frame in frames:
            tense_counts[frame.tense] += 1
        return {
            "total_frames": len(frames),
            "filtered_self_referential": sum(1 for f in frames if _violates_irreflexivity(f)),
            "tense_counts": tense_counts,
            "passed": len(triplets),
        }


def _violates_irreflexivity(frame: EvaluatedTriple) -> bool:
    """Irreflexive predicate with subject == object. Compared by stock id, so two spellings of
    one stock ("삼전", "삼성전자") count as the same endpoint."""
    spec = PREDICATE_DICT.get(frame.predicate, {})
    return bool(spec.get("irreflexive")) and frame.subject.stock_id == frame.object.stock_id
