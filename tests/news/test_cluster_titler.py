"""클러스터 이름 생성 단위 테스트. Gemini 는 부르지 않는다."""

from __future__ import annotations

from datetime import datetime

import pytest

from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.news.transformers.cluster_titler import (
    ClusterTitle,
    Headline,
    TitleTooLong,
    build_title_input,
    load_system_prompt,
    title_clusters,
    validate_cluster_title,
)


def _headline(title: str, day: int | None = 9) -> Headline:
    published = datetime(2026, 9, day, 10, tzinfo=SEOUL_TIMEZONE) if day else None
    return Headline(title=title, published_at=published)


def test_build_title_input_lists_headlines_with_date_and_no_body():
    text = build_title_input(
        [_headline("엘앤에프,  삼성SDI 공급"), _headline("   "), _headline("후속\n보도", day=None)]
    )

    assert text == "[기사 1] 2026-09-09 | 엘앤에프, 삼성SDI 공급\n[기사 2] 날짜 미상 | 후속 보도"


def test_validate_cluster_title_cleans_and_bounds():
    assert (
        validate_cluster_title("  [속보] 삼성SDI  양극재 공급계약 ", 30)
        == "삼성SDI 양극재 공급계약"
    )

    with pytest.raises(ValueError):
        validate_cluster_title("[특징주]", 30)
    with pytest.raises(TitleTooLong):
        validate_cluster_title("아" * 31, 30)


def test_load_system_prompt_injects_max_chars():
    prompt = load_system_prompt(25)

    assert "never more than 25" in prompt
    assert "{max_chars}" not in prompt


def test_title_clusters_isolates_failures_and_skips_empty(caplog):
    calls: list[str] = []

    async def titler(text):
        calls.append(text)
        if "실패" in text:
            raise RuntimeError("llm down")
        if "긴제목" in text:
            return ClusterTitle(title="가" * 40)
        if "[재요청]" in text:
            return ClusterTitle(title="네오볼타 ESS 공급계약")
        if "축약" in text:
            return ClusterTitle(title="네오볼타 ESS 배터리 공급계약 체결 공시 발표")
        return ClusterTitle(title=" 노바티스 피하주사 계약 ")

    titles = title_clusters(
        {
            1: [_headline("알테오젠, 노바티스 계약")],
            2: [_headline("실패 기사")],
            3: [_headline("긴제목 기사")],
            4: [],
            5: [_headline("축약 기사")],
        },
        titler=titler,
        max_concurrency=2,
        max_chars=20,
    )

    assert titles == {1: "노바티스 피하주사 계약", 5: "네오볼타 ESS 공급계약"}
    summary = [r for r in caplog.records if r.levelname == "WARNING"]
    assert len(summary) == 1 and "실패 2/4" in summary[0].getMessage()
    assert len(calls) == 6
    shorten = [c for c in calls if "[재요청]" in c]
    assert len(shorten) == 2
    assert any("20자를 넘는다" in c and "공시 발표" in c for c in shorten)


def test_title_clusters_empty_input_skips_llm():
    async def titler(text):
        raise AssertionError("호출되면 안 된다")

    assert title_clusters({}, titler=titler) == {}


def test_title_clusters_sends_every_candidate_headline():
    seen: list[str] = []

    async def titler(text):
        seen.append(text)
        return ClusterTitle(title="SNT에너지 남부발전 수주")

    headlines = [_headline(f"SNT에너지, 남부발전 수주 {index}보") for index in range(1, 11)]

    assert title_clusters({7: headlines}, titler=titler, max_chars=25) == {
        7: "SNT에너지 남부발전 수주"
    }
    [text] = seen
    assert text.count("\n") == 9
    assert text.splitlines()[0] == "[기사 1] 2026-09-09 | SNT에너지, 남부발전 수주 1보"
    assert text.splitlines()[-1] == "[기사 10] 2026-09-09 | SNT에너지, 남부발전 수주 10보"


def test_title_clusters_skips_cluster_whose_headlines_are_all_blank():
    async def titler(text):
        raise AssertionError("호출되면 안 된다")

    assert title_clusters({1: [_headline("  "), _headline("")]}, titler=titler) == {}


def test_system_prompt_asks_for_one_label_from_several_headlines():
    prompt = load_system_prompt(25)

    assert "several articles" in prompt
    assert "one article headline" not in prompt
