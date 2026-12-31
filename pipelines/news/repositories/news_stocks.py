"""news_stocks 쓰기 (뉴스-종목 연결). 수집 단계가 기사 INSERT 와 같은 SAVEPOINT 안에서 부른다.

연결되는 종목은 관련성 필터를 통과한 제목 종목뿐이고, 행마다 통과 유형(type)을 함께 적는다.
"""

from __future__ import annotations

from typing import Any

import psycopg
from psycopg.rows import dict_row

from pipelines.news.repositories.news_clusters import GRAPH_EVENT_WHERE

LINK_TYPES = ("deal", "risk", "benefit")

INSERT_NEWS_STOCK_SQL = """
INSERT INTO news_stocks (news_id, stock_id, type) VALUES (%(news_id)s, %(stock_id)s, %(type)s)
ON CONFLICT (news_id, stock_id) DO NOTHING
"""


def link_news_stocks(conn: psycopg.Connection, news_id: int, links: list[tuple[int, str]]) -> int:
    """(종목, 유형) 연결을 멱등 적재하고 새 행 수를 돌려준다."""
    inserted = 0
    with conn.cursor() as cur:
        for stock_id, link_type in sorted(links):
            cur.execute(
                INSERT_NEWS_STOCK_SQL,
                {"news_id": news_id, "stock_id": stock_id, "type": link_type},
            )
            inserted += cur.rowcount
    return inserted


def linked_stocks(item: dict[str, Any]) -> list[tuple[int, str]]:
    """기사에 연결할 (종목, 유형). 관련성 필터가 붙인 `_linked_stocks` 를 읽는다. 중복은 처음 것.

    유형이 없거나 모르는 값이면 예외다 — news_stocks.type 은 비어 있으면 안 된다. 관련성 판정을
    거치지 않은 기사(`_linked_stocks` 없음)는 연결할 종목이 없다.
    """
    links: dict[int, str] = {}
    for stock in item.get("_linked_stocks") or []:
        link_type = stock.get("type")
        if link_type not in LINK_TYPES:
            raise ValueError(
                f"연결 유형이 없다: stock_id={stock.get('stock_id')} type={link_type!r} — "
                f"{', '.join(LINK_TYPES)} 중 하나여야 한다"
            )
        links.setdefault(int(stock["stock_id"]), link_type)
    return list(links.items())


SELECT_EVENT_STOCK_LINKS_SQL = f"""
WITH events AS (
  SELECT id FROM news_clusters WHERE {GRAPH_EVENT_WHERE}
),
title_links AS (
  SELECT n.cluster_id, ns.stock_id,
         count(*) FILTER (WHERE ns.type = 'deal')    AS deal_count,
         count(*) FILTER (WHERE ns.type = 'risk')    AS risk_count,
         count(*) FILTER (WHERE ns.type = 'benefit') AS benefit_count
    FROM news AS n
    JOIN news_stocks AS ns ON ns.news_id = n.id
   WHERE n.cluster_id IN (SELECT id FROM events)
   GROUP BY n.cluster_id, ns.stock_id
),
triple_links AS (
  SELECT cluster_id, subject_stock_id AS stock_id
    FROM news_triples WHERE cluster_id IN (SELECT id FROM events)
  UNION
  SELECT cluster_id, object_stock_id
    FROM news_triples WHERE cluster_id IN (SELECT id FROM events)
)
SELECT cluster_id, stock_id,
       COALESCE(t.deal_count, 0)    AS deal_count,
       COALESCE(t.risk_count, 0)    AS risk_count,
       COALESCE(t.benefit_count, 0) AS benefit_count
  FROM title_links AS t
  FULL OUTER JOIN triple_links AS p USING (cluster_id, stock_id)
 ORDER BY cluster_id, stock_id
"""


def select_event_stock_links(conn: psycopg.Connection) -> list[dict]:
    """INVOLVED_IN 으로 올릴 (사건, 종목) 쌍과 유형별 기사 수."""
    with conn.cursor(row_factory=dict_row) as cur:
        return cur.execute(SELECT_EVENT_STOCK_LINKS_SQL).fetchall()
