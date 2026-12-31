from __future__ import annotations

from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.themes.repositories.themes import update_period_change_rates

logger = get_logger(__name__)


def compute_returns(theme_ids: list[int] | None = None) -> int:
    """themes.change_rate_1w/1m/3m 기간 등락률 스냅샷을 최신 테마 일봉 기준으로 갱신한다.
    SQL 한 번이다. 테마 일봉 계산 뒤에 부른다. 값이 바뀐 행 수를 돌려준다."""
    with connection() as conn:
        changed = update_period_change_rates(conn, theme_ids or None)
    logger.info("테마 기간 등락률 갱신: %d테마 변경", changed)
    return changed
