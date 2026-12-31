"""KIS 종목 마스터(.mst) 파싱.

행 구조: [단축코드 9][표준코드(ISIN) 12][한글명 가변][접미 고정폭 필드들].
접미 폭은 KIS 공식 샘플(open-trading-api/stocks_info/kis_{kospi,kosdaq}_code_mst.py)과 같다.
finngraph-etl pipelines/stocks/extractors/kis_stock_master.py 에서 필요한 필드만 옮겼다.
"""

from __future__ import annotations

from dataclasses import dataclass

from pipelines.stocks.models import MasterStock

KOSPI_WIDTHS = [2, 1, 4, 4, 4] + [1] * 26 + [
    9, 5, 5, 1, 1, 1, 2, 1, 1, 1, 2, 2, 2, 3, 1, 3, 12, 12, 8, 15, 21, 2, 7,
    1, 1, 1, 1, 1, 9, 9, 9, 5, 9, 8, 9, 3, 1, 1, 1,
]  # fmt: skip
KOSDAQ_WIDTHS = [2, 1, 4, 4, 4] + [1] * 21 + [
    9, 5, 5, 1, 1, 1, 2, 1, 1, 1, 2, 2, 2, 3, 1, 3, 12, 12, 8, 15, 21, 2, 7,
    1, 1, 1, 1, 9, 9, 9, 5, 9, 8, 9, 3, 1, 1, 1,
]  # fmt: skip

SECURITY_GROUP_STOCK = "ST"

MIN_COMMON_STOCKS = 2000


@dataclass(frozen=True)
class _Layout:
    widths: list[int]
    preferred_index: int
    spac_index: int
    krx100_index: int
    krx300_index: int
    kosdaq150_index: int | None


_LAYOUTS = {
    "KOSPI": _Layout(
        KOSPI_WIDTHS,
        preferred_index=54,
        spac_index=19,
        krx100_index=14,
        krx300_index=57,
        kosdaq150_index=None,
    ),
    "KOSDAQ": _Layout(
        KOSDAQ_WIDTHS,
        preferred_index=49,
        spac_index=14,
        krx100_index=9,
        krx300_index=52,
        kosdaq150_index=25,
    ),
}


def parse_master(content: bytes, exchange: str) -> list[MasterStock]:
    """보통주만 반환한다. ETF·ETN·리츠·펀드는 그룹코드가 ST가 아니라 함께 걸러진다."""
    layout = _LAYOUTS[exchange]
    suffix_length = sum(layout.widths)
    stocks: list[MasterStock] = []
    for row in content.decode("cp949").splitlines():
        if not row.strip():
            continue
        head, suffix = row[:-suffix_length], row[-suffix_length:]
        fields = _split(suffix, layout.widths)
        if fields[0].upper() != SECURITY_GROUP_STOCK:
            continue
        if _flagged(fields[layout.preferred_index]) or _flagged(fields[layout.spac_index]):
            continue
        stocks.append(
            MasterStock(
                ticker=head[:9].strip(),
                isin=head[9:21].strip(),
                name=head[21:].strip(),
                exchange=exchange,
                is_krx100=_yes(fields[layout.krx100_index]),
                is_krx300=_yes(fields[layout.krx300_index]),
                is_kosdaq150=(
                    layout.kosdaq150_index is not None and _yes(fields[layout.kosdaq150_index])
                ),
            )
        )
    return stocks


def ensure_master_size(stocks: list[MasterStock], minimum: int = MIN_COMMON_STOCKS) -> None:
    if len(stocks) < minimum:
        raise ValueError(f"보통주 {len(stocks)}개 — 마스터 파일이 비정상이다(최소 {minimum})")


def _split(value: str, widths: list[int]) -> list[str]:
    fields, offset = [], 0
    for width in widths:
        fields.append(value[offset : offset + width].strip())
        offset += width
    return fields


def _flagged(value: str) -> bool:
    return value.strip().upper() not in ("", "0", "N")


def _yes(value: str) -> bool:
    return value.strip().upper() == "Y"
