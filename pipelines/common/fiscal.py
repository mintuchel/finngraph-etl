"""결산일 → 회계연도. 소스마다 다른 결산일 표기를 같은 연도로 맞춘다."""

from __future__ import annotations

from datetime import date, timedelta

YEAR_END_GRACE = timedelta(days=14)


def fiscal_year_of(period_end: date) -> int:
    """결산일이 속한 해. 1월 초에 끝나는 52·53주 결산은 전년도로 본다.

    같은 결산을 네이버는 실제 날짜(2026.01.03), 야후는 월말(2025-12-31)로 준다.
    """
    return (period_end - YEAR_END_GRACE).year
