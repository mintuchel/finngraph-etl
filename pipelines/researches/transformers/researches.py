"""네이버 리서치 API 응답 → Research.

목록(company?itemCodes=…)과 상세(company/{nid}) item 은 공통 필드가 같고, 상세에만
attachUrl·attachName·prevGoalPrice·priceAtWriteDate 가 더 있다. 숫자는 모두 문자열로 온다.
"""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from decimal import Decimal

from pydantic import BaseModel, field_validator

from pipelines.researches.models import Research
from pipelines.researches.transformers.body import build_body


def _blank_to_none(value):
    if isinstance(value, str) and not value.strip():
        return None
    return value


class _Item(BaseModel):
    nid: int
    itemCode: str
    brokerCode: str
    brokerName: str
    title: str
    content: str
    writeDate: date
    opinionType: str | None = None
    opinionText: str | None = None
    goalPrice: Decimal | None = None
    readCount: int | None = None
    prevGoalPrice: Decimal | None = None
    priceAtWriteDate: Decimal | None = None
    attachUrl: str | None = None
    attachName: str | None = None

    @field_validator(
        "opinionType",
        "opinionText",
        "goalPrice",
        "readCount",
        "prevGoalPrice",
        "priceAtWriteDate",
        "attachUrl",
        "attachName",
        mode="before",
    )
    @classmethod
    def _empty_string_is_none(cls, value):
        return _blank_to_none(value)

    @field_validator("goalPrice", "prevGoalPrice", "priceAtWriteDate")
    @classmethod
    def _zero_price_is_none(cls, value: Decimal | None) -> Decimal | None:
        return None if value is not None and value == 0 else value


def parse_research(item: dict) -> Research:
    """목록 item 또는 상세 응답 1건을 Research 로. 상세 전용 필드는 없으면 None."""
    it = _Item.model_validate(item)
    return Research(
        nid=it.nid,
        ticker=it.itemCode,
        broker_code=it.brokerCode,
        broker_name=it.brokerName,
        title=it.title,
        content=it.content,
        write_date=it.writeDate,
        opinion_type=it.opinionType,
        opinion_text=it.opinionText,
        goal_price=it.goalPrice,
        prev_goal_price=it.prevGoalPrice,
        price_at_write_date=it.priceAtWriteDate,
        read_count=it.readCount,
        attach_url=it.attachUrl,
        attach_name=it.attachName,
    )


def merge_detail(summary: Research, detail: dict) -> Research:
    """목록으로 만든 행에 상세의 전용 필드만 채운다. 나머지는 목록 값을 유지한다."""
    d = parse_research(detail)
    return replace(
        summary,
        attach_url=d.attach_url,
        attach_name=d.attach_name,
        prev_goal_price=d.prev_goal_price,
        price_at_write_date=d.price_at_write_date,
    )


def _years_ago(today: date, years: int) -> date:
    try:
        return today.replace(year=today.year - years)
    except ValueError:
        return today.replace(year=today.year - years, day=28)


def within_years(rows: list[Research], years: int, today: date | None = None) -> list[Research]:
    """작성일이 today 기준 years 년 이내(경계 포함)인 행만."""
    cutoff = _years_ago(today or date.today(), years)
    return [r for r in rows if r.write_date >= cutoff]


def with_body(rows: list[Research]) -> list[Research]:
    """저장 직전 body(태그 제거 본문)를 채운다."""
    return [replace(r, body=build_body(r.content)) for r in rows]
