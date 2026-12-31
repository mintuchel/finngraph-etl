"""종목 별칭 — 큐레이션 CSV 로더.

큐레이션 목록은 기사에서 통용되지만 종목명(국내 KIS·미국 네이버 한글명)에 없는 표기다. 원천은 레포의
pipelines/stocks/data/aliases.csv(alias, ticker, alias_type)이고, sync_aliases 가 돌 때마다
이 CSV 를 읽어 stock_aliases 에 upsert 한다. 소비자(stocks/matcher.py)는 CSV 가 아니라
항상 DB 를 읽는다.

별칭을 추가·수정하려면 CSV 만 고치고 stocks_aliases_sync 를 돌린다. 읽을 때 형식(ticker
대문자 영숫자·alias_type·2자 이상·전역 중복 없음)을 검사하므로 잘못 적으면 job 이 바로 실패한다.
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from pathlib import Path

ALIASES_CSV = Path(__file__).resolve().parents[1] / "data" / "aliases.csv"
CSV_COLUMNS = ("alias", "ticker", "alias_type")
ALIAS_TYPES = frozenset({"ABBR", "SLANG", "VARIANT", "OFFICIAL"})
MIN_ALIAS_LENGTH = 2
_TICKER = re.compile(r"^[0-9][A-Z0-9]{5}$|^[A-Z][A-Z0-9]{0,4}([ .][A-Z])?$")


@dataclass(frozen=True)
class CuratedAlias:
    alias: str
    ticker: str
    alias_type: str


class InvalidAliasesCsv(ValueError):
    """aliases.csv 의 형식 오류. 메시지에 줄 번호를 넣는다."""


def load_aliases(path: Path = ALIASES_CSV) -> list[CuratedAlias]:
    """CSV 를 읽어 검증한 큐레이션 별칭. 빈 줄은 건너뛴다."""
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if tuple(reader.fieldnames or ()) != CSV_COLUMNS:
            raise InvalidAliasesCsv(f"{path.name}: 헤더는 {','.join(CSV_COLUMNS)} 이어야 한다")
        aliases: list[CuratedAlias] = []
        seen: dict[str, int] = {}
        for row in reader:
            line = reader.line_num
            if not any((v or "").strip() for v in row.values()):
                continue
            alias = (row["alias"] or "").strip()
            ticker = (row["ticker"] or "").strip()
            alias_type = (row["alias_type"] or "").strip()
            if len(alias) < MIN_ALIAS_LENGTH:
                raise InvalidAliasesCsv(
                    f"{path.name}:{line}: alias 는 {MIN_ALIAS_LENGTH}자 이상: {alias!r}"
                )
            if not _TICKER.match(ticker):
                raise InvalidAliasesCsv(f"{path.name}:{line}: ticker 는 대문자 영숫자: {ticker!r}")
            if alias_type not in ALIAS_TYPES:
                raise InvalidAliasesCsv(
                    f"{path.name}:{line}: alias_type 은 {sorted(ALIAS_TYPES)} 중 하나: "
                    f"{alias_type!r}"
                )
            if alias in seen:
                raise InvalidAliasesCsv(
                    f"{path.name}:{line}: alias {alias!r} 가 {seen[alias]}행과 겹친다 (전역 유니크)"
                )
            seen[alias] = line
            aliases.append(CuratedAlias(alias, ticker, alias_type))
    return aliases


def curated_rows(
    stock_ids: dict[str, int], aliases: list[CuratedAlias] | None = None
) -> tuple[list[tuple[int, str, str]], int]:
    """큐레이션 목록을 (stock_id, alias, alias_type) 으로 푼다. 기본은 aliases.csv.

    stocks 에 없는 ticker 는 세어 돌려준다.
    """
    rows: list[tuple[int, str, str]] = []
    missing = 0
    for a in load_aliases() if aliases is None else aliases:
        stock_id = stock_ids.get(a.ticker)
        if stock_id is None:
            missing += 1
            continue
        rows.append((stock_id, a.alias, a.alias_type))
    return rows, missing
