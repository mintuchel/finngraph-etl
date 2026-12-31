from __future__ import annotations

from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.stocks.repositories.stock_aliases import upsert_aliases
from pipelines.stocks.repositories.stocks import select_all_stock_ids
from pipelines.stocks.transformers.aliases import curated_rows, load_aliases

logger = get_logger(__name__)


def sync_aliases() -> int:
    """pipelines/stocks/data/aliases.csv 를 읽어 stock_aliases 에 upsert 한다. 새 별칭은 넣고,
    종목·유형이 바뀐 별칭은 고치고, CSV 에서 빠진 행은 지우지 않는다. 새로 들어가거나 바뀐 행 수를
    돌려준다.

    국내·미국 종목을 모두 대상으로 한다. 종목명 자체는 넣지 않는다 — 매처(stocks/matcher.py)가
    stocks.name 을 항상 먼저 포함하고, 별칭은 CSV 가 아니라 이 테이블에서 읽는다.
    """
    aliases = load_aliases()
    with connection() as conn:
        rows, missing = curated_rows(select_all_stock_ids(conn), aliases)
        changed = upsert_aliases(conn, rows)
    logger.info(
        "종목 별칭 동기화: CSV %d, 후보 %d, 신규·변경 %d, 종목 없음 %d",
        len(aliases),
        len(rows),
        changed,
        missing,
    )
    return changed
