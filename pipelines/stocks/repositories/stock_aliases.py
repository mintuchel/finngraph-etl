from __future__ import annotations

import psycopg

UPSERT_ALIAS_SQL = """
INSERT INTO stock_aliases (stock_id, alias, alias_type)
VALUES (%(stock_id)s, %(alias)s, %(alias_type)s)
ON CONFLICT (alias) DO UPDATE
   SET stock_id = EXCLUDED.stock_id, alias_type = EXCLUDED.alias_type
 WHERE (stock_aliases.stock_id, stock_aliases.alias_type)
       IS DISTINCT FROM (EXCLUDED.stock_id, EXCLUDED.alias_type)
"""

SELECT_MATCHER_ROWS_SQL = """
WITH named AS (
    SELECT id, ticker,
           BTRIM(REGEXP_REPLACE(name, '\\s*[(（][^()（）]*[)）]', '', 'g')) AS name
      FROM stocks
)
SELECT alias, stock_id, ticker, name
  FROM (
    SELECT s.name AS alias, s.id AS stock_id, s.ticker, s.name, 0 AS priority, s.id AS order_id
      FROM named AS s
    UNION ALL
    SELECT a.alias, s.id, s.ticker, s.name, 1, a.id
      FROM stock_aliases AS a
      JOIN named AS s ON s.id = a.stock_id
  ) AS rows
 ORDER BY priority, order_id
"""


def upsert_aliases(conn: psycopg.Connection, rows: list[tuple[int, str, str]]) -> int:
    """(stock_id, alias, alias_type) 행을 넣거나 고치고, 새로 들어가거나 바뀐 행 수를 돌려준다.
    CSV 에서 빠진 별칭은 지우지 않는다."""
    changed = 0
    with conn.cursor() as cur:
        for stock_id, alias, alias_type in rows:
            cur.execute(
                UPSERT_ALIAS_SQL, {"stock_id": stock_id, "alias": alias, "alias_type": alias_type}
            )
            changed += cur.rowcount
    return changed


def select_matcher_rows(conn: psycopg.Connection) -> list[tuple[str, int, str, str]]:
    """(alias, stock_id, ticker, name). 종목명 행이 먼저 온다."""
    return [tuple(row) for row in conn.execute(SELECT_MATCHER_ROWS_SQL).fetchall()]
