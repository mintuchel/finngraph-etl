from __future__ import annotations

from pipelines.common.clients.postgres import connection
from pipelines.common.config import get_settings
from pipelines.common.logging import get_logger
from pipelines.themes.repositories.hot_themes import select_hot_themes, sync_hot_themes

logger = get_logger(__name__)


def rank_hot_themes(count: int | None = None) -> int:
    """테마 일봉 최신 거래일의 등락률 상승 상위 count/2 개와 하락 상위 count/2 개(기본
    THEME_HOT_COUNT, 홀수면 내림)를 hot_themes 에 동기화한다 — 같은 거래일에 이미 있는 테마는
    그대로, 새로 뽑힌 테마는 추가, 빠진 테마는 삭제. 한쪽이 모자라면 있는 만큼만 넣는다. 테마 봉이
    없으면 0."""
    count = count or get_settings().theme_hot_count
    per_side = count // 2
    with connection() as conn:
        trade_date, theme_ids = select_hot_themes(conn, per_side)
        if trade_date is None:
            logger.warning("핫테마 선정: 테마 일봉이 없다")
            return 0
        saved = sync_hot_themes(conn, trade_date, theme_ids)
    logger.info("핫테마 선정: %s 기준 %d개 (상승·하락 각 최대 %d)", trade_date, saved, per_side)
    return saved
