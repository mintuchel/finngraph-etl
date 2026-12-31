from __future__ import annotations

from datetime import date

import psycopg

from pipelines.stocks.models import InvestorFlow

UPSERT_FLOW_SQL = """
INSERT INTO stock_investor_flows
  (stock_id, trade_date, individual_net_qty, institution_net_qty,
   foreign_net_qty, foreign_hold_ratio)
VALUES (%(stock_id)s, %(trade_date)s, %(individual)s, %(institution)s, %(foreign)s, %(ratio)s)
ON CONFLICT (stock_id, trade_date) DO UPDATE
   SET individual_net_qty = EXCLUDED.individual_net_qty,
       institution_net_qty = EXCLUDED.institution_net_qty,
       foreign_net_qty = EXCLUDED.foreign_net_qty,
       foreign_hold_ratio = EXCLUDED.foreign_hold_ratio
"""


def upsert_investor_flows(
    conn: psycopg.Connection, stock_ids: dict[str, int], flows: list[InvestorFlow]
) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            UPSERT_FLOW_SQL,
            [
                {
                    "stock_id": stock_ids[f.ticker],
                    "trade_date": f.trade_date,
                    "individual": f.individual_net_qty,
                    "institution": f.institution_net_qty,
                    "foreign": f.foreign_net_qty,
                    "ratio": f.foreign_hold_ratio,
                }
                for f in flows
            ],
        )


SELECT_LATEST_FLOW_DATES_SQL = """
SELECT stock_id, max(trade_date) FROM stock_investor_flows
 WHERE stock_id = ANY(%(stock_ids)s)
 GROUP BY stock_id
"""


def select_latest_flow_dates(conn: psycopg.Connection, stock_ids: list[int]) -> dict[int, date]:
    """종목별 가장 최신 수급 거래일. 수급이 없는 종목은 키가 없다."""
    return dict(conn.execute(SELECT_LATEST_FLOW_DATES_SQL, {"stock_ids": stock_ids}).fetchall())
