from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal


@dataclass(frozen=True)
class Research:
    """researches 테이블 한 행. 목록 API 만으로 만들면 상세 전용 필드(attach_*·prev_goal_price·
    price_at_write_date)는 None 이고, merge_detail 이 채운다."""

    nid: int
    ticker: str
    broker_code: str
    broker_name: str
    title: str
    content: str
    write_date: date
    opinion_type: str | None = None
    opinion_text: str | None = None
    goal_price: Decimal | None = None
    prev_goal_price: Decimal | None = None
    price_at_write_date: Decimal | None = None
    read_count: int | None = None
    attach_url: str | None = None
    attach_name: str | None = None
    body: str | None = None
