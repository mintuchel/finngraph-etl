"""요약 프롬프트 조립·출력 검증 단위 테스트 (Gemini 호출 없음)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from pipelines.news.prompts import summary as summary_prompt
from pipelines.news.transformers.summarizer import (
    KeyPoint,
    NewsSummary,
    PointKind,
    SummaryInvalid,
    build_summary_prompt,
    format_published_date,
    load_system_prompt,
    summarize_news_items,
    validate_summary,
)

SUMMARY = "반도체 장비 수출 규제가 11월 1일부터 시행돼요. 한빛반도체는 국산 소재 조달을 늘려요."


def _point(kind: str, text: str = "규제 대상 장비의 해외 반출이 막혀요.") -> KeyPoint:
    return KeyPoint(kind=PointKind(kind), text=text)


def _draft(*kinds: str, summary: str = SUMMARY) -> NewsSummary:
    return NewsSummary(summary=summary, key_points=[_point(kind) for kind in kinds])


def _item(news_id: int, text: str) -> dict:
    return {
        "_news_id": news_id,
        "title": "제목",
        "_text": text,
        "_published_at": datetime(2026, 9, 9, 1, tzinfo=UTC),
    }


def test_format_published_date_uses_seoul_day():
    assert format_published_date(datetime(2026, 9, 30, 16, tzinfo=UTC)) == "2026년 10월 1일"


def test_format_published_date_missing():
    assert format_published_date(None) == "미상"


def test_build_summary_prompt_includes_published_date():
    item = {
        "title": "제목",
        "_text": "본문 내용",
        "_published_at": datetime(2026, 9, 9, 1, tzinfo=UTC),
    }

    prompt = build_summary_prompt(item)

    assert "[발행일]\n2026년 9월 9일" in prompt
    assert "$published_date" not in prompt


def test_system_prompt_defines_every_point_kind():
    for kind in PointKind:
        assert f"- {kind.value} (" in summary_prompt.SYSTEM


def test_validate_summary_cleans_and_orders_points():
    draft = NewsSummary(
        summary=f"  {SUMMARY}\n",
        key_points=[
            _point("RIPPLE", " 협력사로 주문이 옮겨 갈 수 있어요. "),
            _point("CHANGE"),
            _point("AFFECTED", "규제 대상 장비를 쓰는 회사예요"),
        ],
    )

    result = validate_summary(draft)

    assert result.summary == SUMMARY
    assert [point.kind for point in result.key_points] == [
        PointKind.CHANGE,
        PointKind.AFFECTED,
        PointKind.RIPPLE,
    ]
    assert result.key_points[2].text == "협력사로 주문이 옮겨 갈 수 있어요."


def test_validate_summary_allows_no_points_for_eventless_article():
    assert validate_summary(_draft()).key_points == []


@pytest.mark.parametrize(
    "draft",
    [
        _draft("CHANGE"),
        _draft("CHANGE", "AFFECTED", "SCALE", "RIPPLE"),
        _draft("CHANGE", "CHANGE"),
        _draft("CHANGE", "SCALE", summary="수출 규제가 11월 1일부터 시행된다."),
        NewsSummary(
            summary=SUMMARY,
            key_points=[_point("CHANGE"), _point("SCALE", "계약 금액은 4970억원이다.")],
        ),
        _draft("CHANGE", "SCALE", summary="   "),
    ],
)
def test_validate_summary_rejects_rule_violations(draft):
    with pytest.raises(SummaryInvalid):
        validate_summary(draft)


@pytest.mark.parametrize(
    ("draft", "reason"),
    [
        (
            NewsSummary(
                summary=SUMMARY,
                key_points=[_point("CHANGE"), _point("SCALE", "가" * 59 + "예요.")],
            ),
            "62자",
        ),
        (_draft("CHANGE", "SCALE", summary=" ".join(["규제가 시행돼요."] * 5)), "5문장"),
        (_draft("CHANGE", "SCALE", summary="규제가 시행돼요. " + "가" * 79 + "해요."), "82자"),
    ],
)
def test_validate_summary_rejects_overlong_output(draft, reason):
    with pytest.raises(SummaryInvalid, match=reason):
        validate_summary(draft)


def test_validate_summary_accepts_output_at_the_limits():
    sentence = "매출은 7.0% 늘어난 5조3,139억원이에요."
    draft = NewsSummary(
        summary=" ".join([sentence, "가" * 78 + "요.", sentence, sentence]),
        key_points=[_point("CHANGE"), _point("SCALE", "가" * 58 + "요.")],
    )

    assert len(validate_summary(draft).key_points) == 2


def test_load_system_prompt_injects_length_limits():
    prompt = load_system_prompt()

    assert "never more than 4." in prompt
    assert "never more than 80." in prompt
    assert "never more than 60." in prompt
    assert "{" not in prompt


def test_summarize_news_items_raises_non_retryable_error_instead_of_isolating_it():
    """키 오류는 기사 하나의 실패가 아니다. 삼키지 않고 올린다."""
    from pipelines.common.failures import AuthError

    async def summarizer(text):
        raise AuthError("401 invalid api key")

    with pytest.raises(AuthError):
        summarize_news_items([_item(1, "정상 본문")], summarizer=summarizer, max_concurrency=2)


def test_summarize_news_items_retries_once_and_isolates_failures():
    calls: list[str] = []

    async def summarizer(text):
        calls.append(text)
        if "실패" in text:
            raise RuntimeError("llm down")
        if "[재요청]" in text:
            return _draft("SCALE", "CHANGE")
        if "한번위반" in text or "계속위반" in text:
            return _draft("CHANGE")
        return _draft("CHANGE", "AFFECTED")

    rows = summarize_news_items(
        [
            _item(1, "정상 본문"),
            _item(2, "실패 본문"),
            _item(3, "한번위반 본문"),
        ],
        summarizer=summarizer,
        max_concurrency=2,
    )

    assert sorted(rows) == [
        (
            1,
            SUMMARY,
            [
                {"kind": "CHANGE", "text": "규제 대상 장비의 해외 반출이 막혀요."},
                {"kind": "AFFECTED", "text": "규제 대상 장비의 해외 반출이 막혀요."},
            ],
        ),
        (
            3,
            SUMMARY,
            [
                {"kind": "CHANGE", "text": "규제 대상 장비의 해외 반출이 막혀요."},
                {"kind": "SCALE", "text": "규제 대상 장비의 해외 반출이 막혀요."},
            ],
        ),
    ]
    assert len(calls) == 4
    [retry] = [call for call in calls if "[재요청]" in call]
    assert "한번위반 본문" in retry
    assert "1개" in retry


def test_summarize_news_items_drops_article_still_invalid_after_retry():
    async def summarizer(text):
        return _draft("CHANGE")

    assert summarize_news_items([_item(1, "계속위반 본문")], summarizer=summarizer) == []


def test_summarize_news_items_empty_input_skips_llm():
    async def summarizer(text):
        raise AssertionError("호출되면 안 된다")

    assert summarize_news_items([], summarizer=summarizer) == []
