from __future__ import annotations

import json
from pathlib import Path

from pipelines.researches.transformers.body import build_body

FIXTURE = Path(__file__).parents[1] / "fixtures" / "naver" / "research_97570.json"


def test_build_body_keeps_paragraph_breaks_and_line_breaks():
    html = "<p><strong>3Q26 Review</strong></p><p><br>첫 문장.<br>둘째 문장.</p>"

    assert build_body(html) == "3Q26 Review\n\n첫 문장.\n둘째 문장."


def test_build_body_collapses_whitespace_empty_paragraphs_and_entities():
    html = "<p>매출&nbsp;5,579억원   (YoY -11%)</p><p></p><p>&amp; 영업이익</p>"

    assert build_body(html) == "매출 5,579억원 (YoY -11%)\n\n& 영업이익"


def test_build_body_without_paragraph_tags():
    assert build_body("본문만 <b>있다</b>") == "본문만 있다"


def test_build_body_leaves_dongsa_untouched():
    assert build_body("<p>동사의 실적</p>") == "동사의 실적"


def test_build_body_on_real_fixture():
    rec = json.loads(FIXTURE.read_text())

    body = build_body(rec["content"])

    assert body.startswith("목표주가 37만원, ‘28년 기준으로는 56만원까지 열림\n\n투자의견 Buy")
    assert "<" not in body
    assert "\n\n" in body
