from __future__ import annotations

from pathlib import Path

from pipelines.themes.transformers.judal import parse_stocks, parse_theme_list

FIXTURES = Path(__file__).parents[1] / "fixtures" / "judal"


def test_parse_theme_list_reads_idx_and_tooltip_description():
    themes = parse_theme_list((FIXTURES / "theme_list.html").read_text(encoding="utf-8"))

    by_name = {t.name: t for t in themes}
    assert "ETF" not in by_name
    assert set(by_name) == {"2차전지", "2차전지 장비", "2차전지(소재부품)", "설명없는테마"}
    assert by_name["2차전지"].source_theme_id == 39
    assert by_name["2차전지"].description.startswith("2차전지는 충전과 방전을")
    assert "<br" not in by_name["2차전지"].description
    assert by_name["설명없는테마"].description == ""
    assert all(t.sources == ("judal",) and t.stocks == () for t in themes)


def test_parse_stocks_keeps_kospi_kosdaq_and_alphanumeric_codes():
    stocks = parse_stocks((FIXTURES / "stock_list.html").read_text(encoding="utf-8"))

    tickers = [s.ticker for s in stocks]
    assert tickers == ["010130", "003670", "086520", "247540", "0001A0"]
    assert stocks[0].name == "고려아연"
    assert stocks[0].reason.startswith("아연 제련 과정에서")
    assert stocks[-1].name == "덕양에너젠"
    assert stocks[-1].reason is None
