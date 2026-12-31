from __future__ import annotations

import re

from pydantic import BaseModel

from pipelines.companies.models import UsCompany, stock_image_url

_BR = re.compile(r"<br\s*/?>", re.IGNORECASE)
_BLANK_LINES = re.compile(r"\n{3,}")


class _Overview(BaseModel):
    companyName: str
    summary: str | None = None


def _description(summary: str | None) -> str | None:
    """회사 소개의 <br> 을 줄바꿈으로 바꾼다. 빈 줄은 하나까지만 남긴다."""
    if not summary:
        return None
    text = _BR.sub("\n", summary)
    text = "\n".join(line.strip() for line in text.split("\n"))
    return _BLANK_LINES.sub("\n\n", text).strip() or None


def to_us_company(overview: dict, exchange: str, ticker: str) -> UsCompany:
    o = _Overview.model_validate(overview)
    return UsCompany(
        ticker=ticker,
        exchange=exchange,
        name=o.companyName.strip(),
        description=_description(o.summary),
        image_url=stock_image_url(ticker),
    )
