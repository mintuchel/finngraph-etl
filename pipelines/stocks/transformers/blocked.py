"""수집 금지 종목 — stocks 도메인 레포의 data/blocked_tickers.csv 가 원천이다.

여기 적힌 ticker 는 마스터 동기화(국내 sync_master · 미국 sync_us_master)가 받아오지 않는다.
국내(숫자 6자리 단축코드)와 미국(영문 심볼)은 ticker 가 겹치지 않아 파일 하나에 같이 적는다.
note 는 사람이 읽는 메모라 비워도 된다.

이미 stocks 에 들어온 행은 지우지 않는다. 더 받지 않을 뿐이다.
"""

from __future__ import annotations

import csv
import re
from collections.abc import Collection, Iterable
from pathlib import Path
from typing import Protocol, TypeVar

BLOCKED_TICKERS_CSV = Path(__file__).resolve().parents[1] / "data" / "blocked_tickers.csv"
BLOCKED_CSV_COLUMNS = ("ticker", "note")
_TICKER = re.compile(r"^[A-Z0-9]+([ .][A-Z])?$")


class _HasTicker(Protocol):
    ticker: str


T = TypeVar("T", bound=_HasTicker)


class InvalidBlockedTickersCsv(ValueError):
    """blocked_tickers.csv 의 형식 오류. 메시지에 줄 번호를 넣는다."""


def load_blocked_tickers(path: Path = BLOCKED_TICKERS_CSV) -> frozenset[str]:
    """받지 않을 ticker 집합. 빈 줄은 건너뛴다."""
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        if tuple(reader.fieldnames or ()) != BLOCKED_CSV_COLUMNS:
            raise InvalidBlockedTickersCsv(
                f"{path.name}: 헤더는 {','.join(BLOCKED_CSV_COLUMNS)} 이어야 한다"
            )
        seen: dict[str, int] = {}
        for row in reader:
            line = reader.line_num
            if not any((v or "").strip() for v in row.values() if isinstance(v, str)):
                continue
            ticker = (row["ticker"] or "").strip()
            if not _TICKER.match(ticker):
                raise InvalidBlockedTickersCsv(
                    f"{path.name}:{line}: ticker 는 국내 단축코드나 대문자 영문 심볼: {ticker!r}"
                )
            if ticker in seen:
                raise InvalidBlockedTickersCsv(
                    f"{path.name}:{line}: ticker {ticker!r} 가 {seen[ticker]}행과 겹친다"
                )
            seen[ticker] = line
    return frozenset(seen)


def drop_blocked(stocks: Iterable[T], blocked: Collection[str]) -> list[T]:
    """금지 ticker 를 뺀 목록. 순서는 그대로 둔다."""
    return [s for s in stocks if s.ticker not in blocked]
