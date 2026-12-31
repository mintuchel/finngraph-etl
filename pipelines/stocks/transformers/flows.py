from __future__ import annotations

from datetime import date
from decimal import Decimal

from pydantic import BaseModel

from pipelines.stocks.models import InvestorFlow


class _ExchangeBlock(BaseModel):
    individualNetVolume: int
    organizationNetVolume: int
    foreignNetVolume: int


class _TrendItem(BaseModel):
    localTradedAt: date
    foreignHoldingRatio: Decimal | None = None
    krx: _ExchangeBlock | None = None


def parse_trend(items: list[dict], ticker: str) -> list[InvestorFlow]:
    flows = []
    for raw in items:
        item = _TrendItem.model_validate(raw)
        if item.krx is None:
            continue
        ratio = item.foreignHoldingRatio
        flows.append(
            InvestorFlow(
                ticker=ticker,
                trade_date=item.localTradedAt,
                individual_net_qty=item.krx.individualNetVolume,
                institution_net_qty=item.krx.organizationNetVolume,
                foreign_net_qty=item.krx.foreignNetVolume,
                foreign_hold_ratio=ratio.quantize(Decimal("0.0001")) if ratio is not None else None,
            )
        )
    return flows
