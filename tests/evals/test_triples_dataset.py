"""triples 골든셋 로더·검증과 평가 러너 연결 테스트. LLM·jev 는 부르지 않는다."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

pytest.importorskip(
    "pipelines.triples.ontology.predicate_dict",
    reason="비공개 ontology가 없는 체크아웃(CI)에서는 스킵",
)

from evals.triples import run  # noqa: E402
from evals.triples.dataset import build_item, load_cases, validate  # noqa: E402

PATH = Path("gold/반도체/01.json")


def _record(**overrides) -> dict:
    record = {
        "link": "https://t/1",
        "published_at": "2026-06-09",
        "title": "SK하이닉스, 한미반도체에 발주",
        "body": [
            "한미반도체는 SK하이닉스로부터 HBM4 제조용 TC 본더 장비를 수주했다고 공시했다.",
            "하이닉스는 엔비디아에 HBM 을 공급한다. 테스트는 끝났다.",
        ],
        "mentions": [
            {"name": "SK하이닉스", "surfaces": ["SK하이닉스", "하이닉스"], "role": "company"},
            {"name": "한미반도체", "surfaces": ["한미반도체"], "role": "company"},
            {"name": "엔비디아", "surfaces": ["엔비디아"], "role": "company"},
            {"name": "테스", "surfaces": ["테스"], "role": "not_company"},
        ],
        "triples": [
            {
                "subject": "한미반도체",
                "relation": "SUPPLIES_TO",
                "object": "SK하이닉스",
                "item": "HBM4 제조용 TC 본더",
                "tense": "past_or_present_fact",
            }
        ],
        "label_status": "draft_2026-11-15",
    }
    record.update(overrides)
    return record


def _triple(**overrides) -> dict:
    return {**_record()["triples"][0], **overrides}


def test_valid_record_passes():
    validate(PATH, _record())


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"triples": [_triple(object="테스")]}, "role 이 company 가 아니다"),
        ({"triples": [_triple(object="삼성전자")]}, "mentions 에 없다"),
        ({"triples": [_triple(relation="INVESTS_IN")]}, "relation"),
        ({"triples": [_triple(tense="past")]}, "tense"),
        ({"triples": [_triple(item=None)]}, "item 이 없다"),
        ({"triples": [_triple(item="TC 본더 장비 일체")]}, "그대로 없다"),
        ({"triples": [_triple(relation="PARTNERS_WITH")]}, "item 을 받지 않는다"),
        ({"triples": [_triple(source_sentence="x")]}, "모르는 키"),
    ],
)
def test_invalid_triples_are_rejected(overrides, message):
    with pytest.raises(RuntimeError, match=message):
        validate(PATH, _record(**overrides))


def test_mentions_need_a_role_unless_the_file_is_unlabeled():
    mentions = [{"name": "한미반도체", "surfaces": ["한미반도체"], "role": None}]

    validate(PATH, _record(mentions=mentions, triples=[], label_status="unlabeled"))
    with pytest.raises(RuntimeError, match="role"):
        validate(PATH, _record(mentions=mentions, triples=[]))


def test_surface_must_appear_in_title_or_body():
    mentions = [{"name": "삼성전자", "surfaces": ["삼전"], "role": "company"}]

    with pytest.raises(RuntimeError, match="제목·본문에 없다"):
        validate(PATH, _record(mentions=mentions, triples=[]))


def _write(tmp_path: Path, record: dict) -> Path:
    folder = tmp_path / "반도체"
    folder.mkdir()
    (folder / "01.json").write_text(json.dumps(record, ensure_ascii=False), encoding="utf-8")
    return tmp_path


def test_load_cases_takes_category_from_the_folder_and_joins_the_body(tmp_path):
    [case] = load_cases(_write(tmp_path, _record()))

    assert case["id"] == "반도체/01" and case["category"] == "반도체"
    assert case["body"].count("\n") == 1
    assert case["triples"][0]["optional"] is False and case["triples"][0]["alt_relations"] == []


def test_build_item_makes_a_matcher_and_ids_from_mentions(tmp_path):
    item = build_item(load_cases(_write(tmp_path, _record()))[0])

    assert item["_names"] == {1: "SK하이닉스", 2: "한미반도체", 3: "엔비디아", 4: "테스"}
    assert item["_roles"] == {1: "company", 2: "company", 3: "company", 4: "not_company"}
    assert [
        (m.text, m.entry.stock_id) for m in item["_stock_matcher"].extract("하이닉스와 테스")
    ] == [
        ("하이닉스", 1),
        ("테스", 4),
    ]
    gold = item["_gold_triples"][0]
    assert (gold["subject_stock_id"], gold["object_stock_id"]) == (2, 1)


def test_gold_entities_run_feeds_the_production_workflow_with_gold_companies(tmp_path):
    """--gold-entities 경로 — 제목·본문만 넣고, 골드 role 이 company 인 종목만 1단에 간다."""
    from pipelines.triples.nodes.entity_filter import EntityFilter

    seen: list[tuple[str, list[str]]] = []

    class _Extractor:
        async def extract(self, text, entities):
            seen.append((text, [e.text for e in entities]))
            return []

    class _Evaluator:
        async def evaluate(self, text, candidates):
            return [], {}

    item = build_item(load_cases(_write(tmp_path, _record()))[0])

    rows, info = asyncio.run(
        run.extract(item, EntityFilter(run.gold_judge(item)), _Extractor(), _Evaluator())
    )

    assert rows == []
    [(text, entities)] = seen
    assert text.startswith("SK하이닉스, 한미반도체에 발주\n한미반도체는")
    assert entities == ["SK하이닉스", "한미반도체", "하이닉스", "엔비디아"]
    assert info["entity_stock_ids"] == [1, 2, 3]
    assert info["judgements"]["테스"] == "not_company"


def test_triple_must_not_end_at_a_non_company():
    side = {
        "subject": "SK하이닉스",
        "relation": "SUPPLIES_TO",
        "object": "엔비디아",
        "item": "HBM",
        "tense": "past_or_present_fact",
        "optional": True,
    }
    validate(PATH, _record(triples=[_triple(), side]))
    with pytest.raises(RuntimeError, match="role 이 company 가 아니다"):
        validate(PATH, _record(triples=[_triple(), {**side, "object": "테스"}]))
