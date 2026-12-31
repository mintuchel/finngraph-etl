from __future__ import annotations


def test_merge_reason_keeps_the_longer_sentence() -> None:
    from pipelines.themes.transformers.merger import _merge_reason

    assert (
        _merge_reason("배터리 셀 생산", "전기차용 중대형 배터리 매출 비중")
        == "전기차용 중대형 배터리 매출 비중"
    )
    assert (
        _merge_reason("전기차용 중대형 배터리 매출 비중", "배터리 셀 생산")
        == "전기차용 중대형 배터리 매출 비중"
    )


def test_merge_reason_prefers_kept_side_on_tie() -> None:
    from pipelines.themes.transformers.merger import _merge_reason

    assert _merge_reason("양극재 공급", "음극재 공급") == "양극재 공급"


def test_merge_reason_takes_the_only_available_side() -> None:
    from pipelines.themes.transformers.merger import _merge_reason

    assert _merge_reason(None, "양극재 공급") == "양극재 공급"
    assert _merge_reason("양극재 공급", None) == "양극재 공급"
    assert _merge_reason("  ", "양극재 공급") == "양극재 공급"


def test_merge_reason_without_any_text_is_none() -> None:
    from pipelines.themes.transformers.merger import _merge_reason

    assert _merge_reason(None, None) is None
    assert _merge_reason("  ", None) is None


def test_merge_batch_unions_stocks_and_merges_shared_reasons() -> None:
    from pipelines.themes.models import Theme, ThemeStock
    from pipelines.themes.transformers.merger import merge_batch

    kept = Theme(
        name="2차전지",
        sources=("judal",),
        stocks=[
            ThemeStock(name="삼성SDI", ticker="006400", reason="배터리 셀 생산"),
            ThemeStock(name="LG에너지솔루션", ticker="373220", reason=None),
        ],
    )
    duplicate = Theme(
        name="2차 전지",
        sources=("naver",),
        stocks=[
            ThemeStock(name="삼성SDI", ticker="006400", reason="전기차용 중대형 배터리 매출 비중"),
            ThemeStock(name="LG에너지솔루션", ticker="373220", reason="북미 합작 공장 증설"),
            ThemeStock(name="에코프로비엠", ticker="247540", reason="양극재 공급"),
        ],
    )

    [result] = merge_batch([kept, duplicate])

    reasons = {c.ticker: c.reason for c in result.stocks}

    assert reasons["006400"] == "전기차용 중대형 배터리 매출 비중"
    assert reasons["373220"] == "북미 합작 공장 증설"
    assert reasons["247540"] == "양극재 공급"
    assert [c.ticker for c in result.stocks] == ["006400", "373220", "247540"]


def test_merge_batch_keeps_first_source_order() -> None:
    from pipelines.themes.models import Theme, ThemeStock
    from pipelines.themes.transformers.merger import merge_batch

    first = Theme(
        name="반도체", sources=("judal",), stocks=[ThemeStock(name="삼성전자", ticker="005930")]
    )
    second = Theme(
        name="반도체", sources=("naver",), stocks=[ThemeStock(name="삼성전자", ticker="005930")]
    )

    [result] = merge_batch([first, second])

    assert result.sources[0] == "judal"
    assert result.sources == ("judal", "naver")


def test_merge_batch_does_not_repeat_the_same_source() -> None:
    from pipelines.themes.models import Theme, ThemeStock
    from pipelines.themes.transformers.merger import merge_batch

    stock = [ThemeStock(name="삼성전자", ticker="005930")]
    themes = [
        Theme(name="반도체", sources=("judal",), stocks=stock),
        Theme(name="반 도체", sources=("naver",), stocks=stock),
        Theme(name="반도체", sources=("naver",), stocks=stock),
    ]

    [result] = merge_batch(themes)

    assert result.sources == ("judal", "naver")


def test_merge_existing_renames_theme_to_db_name_when_normalized_name_matches() -> None:
    from pipelines.themes.models import Theme, ThemeStock
    from pipelines.themes.transformers.merger import merge_existing

    crawled = Theme(
        name="2차 전지", sources=("naver",), stocks=[ThemeStock(name="삼성SDI", ticker="006400")]
    )
    existing = {"2차전지": {"006400"}}

    [result] = merge_existing([crawled], existing)

    assert result.name == "2차전지"
    assert [c.ticker for c in result.stocks] == ["006400"]


def test_merge_existing_renames_parenthetical_variant_with_heavy_stock_overlap() -> None:
    from pipelines.themes.models import Theme, ThemeStock
    from pipelines.themes.transformers.merger import merge_existing

    tickers = ["005930", "000660", "035420", "035720", "051910"]
    crawled = Theme(
        name="메타버스(Metaverse)",
        sources=("naver",),
        stocks=[ThemeStock(name=f"종목{t}", ticker=t) for t in tickers + ["247540"]],
    )
    existing = {"메타버스": set(tickers)}

    [result] = merge_existing([crawled], existing)

    assert result.name == "메타버스"
    assert "247540" in {c.ticker for c in result.stocks}


def test_merge_existing_keeps_new_theme_untouched() -> None:
    from pipelines.themes.models import Theme, ThemeStock
    from pipelines.themes.transformers.merger import merge_existing

    new = Theme(
        name="우주항공", sources=("judal",), stocks=[ThemeStock(name="한화에어로", ticker="012450")]
    )
    existing = {"반도체": {"005930"}}

    assert merge_existing([new], existing) == [new]
    assert new.name == "우주항공"


def test_merge_existing_merges_two_themes_that_map_to_the_same_db_theme() -> None:
    from pipelines.themes.models import Theme, ThemeStock
    from pipelines.themes.transformers.merger import merge_existing

    first = Theme(
        name="2차 전지", sources=("judal",), stocks=[ThemeStock(name="삼성SDI", ticker="006400")]
    )
    second = Theme(
        name="2차전지",
        sources=("naver",),
        stocks=[ThemeStock(name="에코프로비엠", ticker="247540")],
    )
    existing = {"2차전지": {"006400"}}

    [result] = merge_existing([first, second], existing)

    assert result.name == "2차전지"
    assert [c.ticker for c in result.stocks] == ["006400", "247540"]
    assert result.sources == ("judal", "naver")


def test_merge_existing_passes_everything_through_when_db_is_empty() -> None:
    from pipelines.themes.models import Theme, ThemeStock
    from pipelines.themes.transformers.merger import merge_existing

    themes = [
        Theme(
            name="반도체", sources=("judal",), stocks=[ThemeStock(name="삼성전자", ticker="005930")]
        ),
        Theme(
            name="2차전지", sources=("naver",), stocks=[ThemeStock(name="삼성SDI", ticker="006400")]
        ),
    ]

    assert merge_existing(themes, {}) == themes
