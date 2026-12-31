from __future__ import annotations

import json

from pipelines.triples.models import RawEvaluationList
from pipelines.triples.ontology.predicate_dict import REGISTERED_PREDICATES
from pipelines.triples.prompts import triple_evaluation as ep


def _evaluations():
    return [
        e
        for ex in ep._EXAMPLES
        for e in RawEvaluationList.model_validate(json.loads(ex["output"])).evaluations
    ]


def test_few_shot_parses_and_has_both_verdicts():
    evaluations = _evaluations()
    assert any(e.supported for e in evaluations)
    assert any(not e.supported for e in evaluations)
    for e in evaluations:
        if e.supported:
            assert e.evidence and e.tense
        else:
            assert e.evidence is None and e.tense is None


def test_system_prompt_renders_predicate_definitions():
    for predicate in REGISTERED_PREDICATES:
        assert f"- {predicate}:" in ep._SYSTEM_MESSAGE


def test_system_prompt_has_verification_rules_and_no_polarity():
    s = ep._SYSTEM
    assert (
        "supported" in s
        and "direction" in s
        and "co-mention" in s.lower().replace("co-mentioned", "co-mention")
    )
    assert "polarity" not in s.lower() and "impact" not in s.lower()


def test_prompt_formats_without_template_errors():
    msgs = ep.PROMPT.format_messages(
        text="본문", frames="[0] subject=A | predicate=SUPPLIES_TO | object=B"
    )
    assert msgs[-1].content.endswith("[0] subject=A | predicate=SUPPLIES_TO | object=B")


def test_supported_description_keeps_denied_and_terminated_as_stated():
    from pipelines.triples.models import RawEvaluation

    desc = RawEvaluation.model_fields["supported"].description
    assert "denies or terminates" in desc and "(true)" in desc
    assert list(RawEvaluation.model_fields).index("reason") < list(
        RawEvaluation.model_fields
    ).index("supported")
    for e in ep._EXAMPLES:
        body = e["output"]
        assert body.index('"reason"') < body.index('"supported"')


def test_system_prompt_rejects_technology_transfer_and_stake_disposal():
    s = ep._SYSTEM
    assert "기술이전" in s and "SUPPLIES_TO" in s
    assert "지분 매각" in s and "OWNS_STAKE_IN" in s


def test_system_prompt_treats_a_signed_contract_as_fact():
    s = ep._SYSTEM
    assert "계약을 맺었다" in s and "수주했다" in s
    assert "even when delivery" in s
