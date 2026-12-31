from __future__ import annotations

from dataclasses import asdict
from datetime import date

import psycopg

from pipelines.researches.models import Research

SELECT_EXISTING_NIDS_SQL = """
SELECT nid FROM researches WHERE nid = ANY(%(nids)s)
"""

UPSERT_RESEARCH_SQL = """
INSERT INTO researches
  (nid, stock_id, broker_code, broker_name, title, content, body, opinion_type, opinion_text,
   goal_price, prev_goal_price, price_at_write_date, read_count, attach_url, attach_name,
   write_date)
VALUES (%(nid)s, %(stock_id)s, %(broker_code)s, %(broker_name)s, %(title)s, %(content)s,
        %(body)s, %(opinion_type)s, %(opinion_text)s, %(goal_price)s, %(prev_goal_price)s,
        %(price_at_write_date)s, %(read_count)s, %(attach_url)s, %(attach_name)s,
        %(write_date)s)
ON CONFLICT (nid) DO UPDATE
   SET title = EXCLUDED.title,
       content = EXCLUDED.content,
       body = EXCLUDED.body,
       opinion_type = EXCLUDED.opinion_type,
       opinion_text = EXCLUDED.opinion_text,
       goal_price = EXCLUDED.goal_price,
       prev_goal_price = COALESCE(EXCLUDED.prev_goal_price, researches.prev_goal_price),
       price_at_write_date = COALESCE(EXCLUDED.price_at_write_date, researches.price_at_write_date),
       read_count = COALESCE(EXCLUDED.read_count, researches.read_count),
       attach_url = COALESCE(EXCLUDED.attach_url, researches.attach_url),
       attach_name = COALESCE(EXCLUDED.attach_name, researches.attach_name)
"""

SELECT_STOCK_IDS_WITH_REPORTS_SQL = "SELECT DISTINCT stock_id FROM researches"


def select_existing_nids(conn: psycopg.Connection, nids: list[int]) -> set[int]:
    """이미 들어온 nid. 상세를 다시 받지 않기 위해 쓴다."""
    if not nids:
        return set()
    rows = conn.execute(SELECT_EXISTING_NIDS_SQL, {"nids": list(nids)}).fetchall()
    return {nid for (nid,) in rows}


def upsert_researches(
    conn: psycopg.Connection, stock_ids: dict[str, int], rows: list[Research]
) -> None:
    """rows 는 with_body 를 거쳐 body(태그 제거 본문)가 채워진 상태여야 한다."""
    with conn.cursor() as cur:
        cur.executemany(
            UPSERT_RESEARCH_SQL,
            [{**asdict(r), "stock_id": stock_ids[r.ticker]} for r in rows],
        )


def select_stock_ids_with_reports(conn: psycopg.Connection) -> set[int]:
    """리서치가 한 건이라도 있는 종목."""
    return {i for (i,) in conn.execute(SELECT_STOCK_IDS_WITH_REPORTS_SQL).fetchall()}


SELECT_LATEST_WRITE_DATE_SQL = "SELECT max(write_date) FROM researches"


def select_latest_write_date(conn: psycopg.Connection) -> date | None:
    """리서치 전체에서 가장 최신 작성일. 행이 없으면 None."""
    return conn.execute(SELECT_LATEST_WRITE_DATE_SQL).fetchone()[0]
