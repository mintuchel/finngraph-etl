from __future__ import annotations

from pydantic import BaseModel


class _NaverDetail(BaseModel):
    comment1: str | None = None
    comment2: str | None = None
    comment3: str | None = None


def to_description(detail: dict) -> str | None:
    """네이버 기업개요 3줄을 줄바꿈으로 잇는다."""
    parsed = _NaverDetail.model_validate(detail)
    comments = (parsed.comment1, parsed.comment2, parsed.comment3)
    lines = [c.strip() for c in comments if c and c.strip()]
    return "\n".join(lines) or None
