from __future__ import annotations

import json

from pipelines.triples.models import RawTripleList
from pipelines.triples.ontology.predicate_dict import REGISTERED_PREDICATES
from pipelines.triples.prompts import triple_extraction as rp


def _frames():
    return [
        f
        for ex in rp._EXAMPLES
        for f in RawTripleList.model_validate(json.loads(ex["output"])).frames
    ]


def test_few_shot_outputs_cover_every_registered_predicate_and_nothing_else():
    assert {f.predicate for f in _frames()} == REGISTERED_PREDICATES


def test_few_shot_has_one_direction_per_symmetric_pair():
    pairs = [
        frozenset((f.subject, f.object))
        for f in _frames()
        if f.predicate in ("COMPETES_WITH", "PARTNERS_WITH")
    ]
    assert pairs and len(pairs) == len(set(pairs))


def test_system_prompt_states_symmetric_rule_and_keeps_no_numbers_rule():
    s = rp._SYSTEM
    assert "monetary amounts, or percentage shares" in s
    assert "COMPETES_WITH" in s and "PARTNERS_WITH" in s and "one direction" in s
    assert "for that predicate" in s


def test_prompt_formats_without_template_errors():
    msgs = rp.PROMPT.format_messages(text="본문", entities="- A사\n- B사")
    assert msgs[-1].content.endswith("- A사\n- B사")
