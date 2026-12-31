"""hot_themes 조회·적재. 선정의 원천(theme_candles_daily)은 읽기만 한다.

hot_themes 는 거래일별 핫테마 집합이다 — 순서·등락률·거래대금은 두지 않고 (trade_date, theme_id)
만 남긴다. 정렬·거래대금은 서버·프론트가 theme_candles_daily 를 조인해 읽는다.
"""

from __future__ import annotations

from datetime import date

import psycopg

SELECT_LATEST_TRADE_DATE_SQL = (
    "SELECT max(trade_date) FROM theme_candles_daily WHERE change_rate IS NOT NULL"
)

SELECT_HOT_THEMES_SQL = """
(SELECT theme_id
   FROM theme_candles_daily
  WHERE trade_date = %(trade_date)s AND change_rate > 0
  ORDER BY change_rate DESC, theme_id
  LIMIT %(per_side)s)
UNION ALL
(SELECT theme_id
   FROM theme_candles_daily
  WHERE trade_date = %(trade_date)s AND change_rate < 0
  ORDER BY change_rate ASC, theme_id
  LIMIT %(per_side)s)
"""

INSERT_HOT_THEME_SQL = """
INSERT INTO hot_themes (trade_date, theme_id)
VALUES (%(trade_date)s, %(theme_id)s)
ON CONFLICT (trade_date, theme_id) DO NOTHING
"""

DELETE_DROPPED_SQL = """
DELETE FROM hot_themes
 WHERE trade_date = %(trade_date)s
   AND NOT (theme_id = ANY(%(theme_ids)s))
"""

SELECT_LATEST_THEME_IDS_SQL = """
SELECT theme_id
  FROM hot_themes
 WHERE trade_date = (SELECT max(trade_date) FROM hot_themes)
 ORDER BY theme_id
"""


def select_hot_themes(conn: psycopg.Connection, per_side: int) -> tuple[date | None, list[int]]:
    """테마 일봉 최신 거래일의 등락률 상승 상위 per_side 개 + 하락 상위 per_side 개의 theme_id
    (상승 큰 순, 이어서 하락 큰 순). 봉이 없으면 (None, [])."""
    (trade_date,) = conn.execute(SELECT_LATEST_TRADE_DATE_SQL).fetchone()
    if trade_date is None:
        return None, []
    rows = conn.execute(
        SELECT_HOT_THEMES_SQL, {"trade_date": trade_date, "per_side": per_side}
    ).fetchall()
    return trade_date, [theme_id for (theme_id,) in rows]


def sync_hot_themes(conn: psycopg.Connection, trade_date: date, theme_ids: list[int]) -> int:
    """거래일 하나의 집합을 theme_ids 로 맞춘다. 이미 있으면 그대로, 없으면 추가, 빠지면 삭제.
    남긴 행 수를 돌려준다."""
    with conn.cursor() as cur:
        cur.executemany(
            INSERT_HOT_THEME_SQL,
            [{"trade_date": trade_date, "theme_id": theme_id} for theme_id in theme_ids],
        )
        cur.execute(DELETE_DROPPED_SQL, {"trade_date": trade_date, "theme_ids": theme_ids})
    return len(theme_ids)


def select_latest_theme_ids(conn: psycopg.Connection) -> list[int]:
    """가장 최근 거래일의 핫테마 id (theme_id 순). 없으면 빈 목록."""
    return [theme_id for (theme_id,) in conn.execute(SELECT_LATEST_THEME_IDS_SQL).fetchall()]
