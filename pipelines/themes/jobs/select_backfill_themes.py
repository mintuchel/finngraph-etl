from __future__ import annotations

from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.themes.repositories.theme_stocks import (
    select_theme_ids,
    select_theme_ids_with_short_history,
)

logger = get_logger(__name__)

MAX_LAG_DAYS = 14


def select_backfill_themes(all_themes: bool = False) -> list[int]:
    """처음부터 다시 계산할 테마 id. 과거 봉이 부족한 테마만 고르고, all_themes 면 편입 종목이
    있는 테마 전부다."""
    with connection() as conn:
        if all_themes:
            theme_ids = select_theme_ids(conn)
        else:
            theme_ids = select_theme_ids_with_short_history(conn, MAX_LAG_DAYS)
    logger.info("테마 봉 백필 대상 %d테마 (전체=%s)", len(theme_ids), all_themes)
    return theme_ids
