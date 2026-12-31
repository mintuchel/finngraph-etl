from __future__ import annotations

import psycopg

from pipelines.common.clients.postgres import connection
from pipelines.common.failures import check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.stocks.repositories.stocks import select_stock_ids
from pipelines.themes.repositories.theme_stocks import upsert_theme_stocks
from pipelines.themes.repositories.themes import upsert_theme
from pipelines.themes.snapshots import read_snapshot

logger = get_logger(__name__)


def load_themes(merged_path: str) -> int:
    """병합 결과를 themes · theme_stocks에 증분 반영한다. 적재한 테마 수를 돌려준다.

    테마마다 savepoint를 잡아 하나가 실패해도 나머지는 적재한다. 바깥 트랜잭션을 여기서 명시적으로
    열어야 안쪽 conn.transaction()이 savepoint가 된다(열린 트랜잭션이 없으면 커밋하는 최상위
    트랜잭션이 되어 테마마다 커밋된다).
    """
    themes = read_snapshot(merged_path)
    tickers = sorted({s.ticker for t in themes for s in t.stocks})
    loaded = linked = unmatched = failed = 0

    with connection() as conn, conn.transaction():
        stock_ids = select_stock_ids(conn, tickers)
        for theme in themes:
            matched = [s for s in theme.stocks if s.ticker in stock_ids]
            try:
                with conn.transaction():
                    theme_id = upsert_theme(
                        conn, theme.name, theme.description, list(theme.sources)
                    )
                    upsert_theme_stocks(conn, theme_id, stock_ids, matched)
            except psycopg.Error as exc:
                failed += 1
                logger.warning("테마 적재 실패 %s: %r", theme.name, exc)
                continue
            loaded += 1
            linked += len(matched)
            unmatched += len(theme.stocks) - len(matched)

    logger.info(
        "테마 적재: 테마 %d, 편입 %d, 미매칭 %d, 실패 %d", loaded, linked, unmatched, failed
    )
    check_failure_rate(failed, len(themes))
    return loaded
