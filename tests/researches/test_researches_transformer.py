from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError

from pipelines.researches.models import Research
from pipelines.researches.transformers.researches import (
    merge_detail,
    parse_research,
    within_years,
)

FIXTURES = Path(__file__).parents[1] / "fixtures" / "naver"


def _fixture_list_items() -> list[dict]:
    return json.loads((FIXTURES / "research_list_005930.json").read_text())["items"]


def _fixture_detail() -> dict:
    return json.loads((FIXTURES / "research_97570.json").read_text())


def _row(**overrides) -> Research:
    base = {
        "nid": 1,
        "ticker": "005930",
        "broker_code": "61",
        "broker_name": "iM증권",
        "title": "t",
        "content": "<p>c</p>",
        "write_date": date(2026, 11, 4),
    }
    return Research(**{**base, **overrides})


def test_parse_research_maps_list_item():
    r = parse_research(_fixture_list_items()[0])

    assert (r.nid, r.ticker, r.broker_code, r.broker_name) == (97570, "005930", "61", "iM증권")
    assert r.title == "STRESS TEST" and r.content.startswith("<p><strong>")
    assert r.goal_price == Decimal("370000")
    assert (r.opinion_type, r.opinion_text) == ("buy", "Buy")
    assert r.write_date == date(2026, 11, 4) and r.read_count == 45879
    assert r.attach_url is None and r.prev_goal_price is None and r.price_at_write_date is None


def test_parse_research_blank_or_zero_price_is_none():
    item = _fixture_list_items()[0]
    for value in ("", "0", None):
        assert parse_research({**item, "goalPrice": value}).goal_price is None
    assert parse_research({**item, "opinionType": ""}).opinion_type is None


def test_parse_research_rejects_missing_required_fields():
    item = {k: v for k, v in _fixture_list_items()[0].items() if k != "writeDate"}
    with pytest.raises(ValidationError):
        parse_research(item)


def test_merge_detail_fills_detail_only_fields():
    summary = parse_research(_fixture_list_items()[0])

    r = merge_detail(summary, _fixture_detail())

    assert r.nid == 97570 and r.title == summary.title
    assert r.attach_url.endswith(".pdf") and r.attach_name == "[04073659]_005930.pdf"
    assert r.prev_goal_price == Decimal("480000")
    assert r.price_at_write_date == Decimal("219500")


def test_within_years_boundary_inclusive():
    today = date(2026, 11, 13)
    rows = [
        _row(nid=1, write_date=date(2024, 11, 13)),
        _row(nid=2, write_date=date(2024, 11, 12)),
        _row(nid=3, write_date=date(2026, 11, 1)),
    ]

    assert [r.nid for r in within_years(rows, 2, today)] == [1, 3]


def test_within_years_handles_leap_day():
    assert within_years([_row(write_date=date(2026, 2, 28))], 2, date(2028, 2, 29))
