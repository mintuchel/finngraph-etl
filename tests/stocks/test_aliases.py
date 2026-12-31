from __future__ import annotations

from pathlib import Path

import pytest

from pipelines.stocks.transformers.aliases import (
    ALIASES_CSV,
    CuratedAlias,
    InvalidAliasesCsv,
    curated_rows,
    load_aliases,
)

CURATED_ALIASES = load_aliases()


def test_curated_rows_resolve_tickers_and_count_missing():
    rows, missing = curated_rows({"005930": 11, "000660": 13})

    assert (11, "삼전", "ABBR") in rows
    assert (13, "하이닉스", "ABBR") in rows
    assert all(stock_id in (11, 13) for stock_id, _, _ in rows)
    assert missing == len(CURATED_ALIASES) - len(rows)


def test_curated_rows_accepts_explicit_aliases():
    rows, missing = curated_rows({"005930": 11}, [CuratedAlias("삼전", "005930", "ABBR")])
    assert (rows, missing) == ([(11, "삼전", "ABBR")], 0)


def test_shipped_csv_loads_and_is_well_formed():
    assert ALIASES_CSV.name == "aliases.csv"
    assert len(CURATED_ALIASES) > 50
    assert CuratedAlias("삼전", "005930", "ABBR") in CURATED_ALIASES


def _csv(tmp_path: Path, body: str, header: str = "alias,ticker,alias_type") -> Path:
    p = tmp_path / "aliases.csv"
    p.write_text(f"{header}\n{body}", encoding="utf-8")
    return p


def test_load_aliases_skips_blank_lines_and_strips(tmp_path):
    body = " 삼전 , 005930 , ABBR \n\n,,\n하닉,000660,ABBR\nApple,AAPL,VARIANT\n버크셔,BRK B,ABBR\n"
    assert load_aliases(_csv(tmp_path, body)) == [
        CuratedAlias("삼전", "005930", "ABBR"),
        CuratedAlias("하닉", "000660", "ABBR"),
        CuratedAlias("Apple", "AAPL", "VARIANT"),
        CuratedAlias("버크셔", "BRK B", "ABBR"),
    ]


@pytest.mark.parametrize(
    ("body", "message"),
    [
        ("삼,005930,ABBR", "2자 이상"),
        ("삼전,5930,ABBR", "대문자 영숫자"),
        ("애플,aapl,VARIANT", "대문자 영숫자"),
        ("삼전,005930,NICK", "alias_type"),
        ("삼전,005930,ABBR\n삼전,000660,ABBR", "겹친다"),
    ],
)
def test_load_aliases_rejects_malformed_rows_with_line_number(tmp_path, body, message):
    with pytest.raises(InvalidAliasesCsv, match=message) as exc:
        load_aliases(_csv(tmp_path, body))
    assert "aliases.csv:" in str(exc.value)


def test_load_aliases_rejects_wrong_header(tmp_path):
    with pytest.raises(InvalidAliasesCsv, match="헤더"):
        load_aliases(_csv(tmp_path, "삼전,005930,ABBR", header="name,code,type"))
