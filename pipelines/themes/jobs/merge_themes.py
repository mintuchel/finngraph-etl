"""소스별 추출 결과를 하나의 테마 목록으로 합친다.

종목 검증 → 배치 내 중복 테마 합집합 → 기존 DB 테마와 이름 맞추기 → 소형·대형 테마 제외 순서다.
DB 조회는 여기서만 하고 transformers에는 결과만 넘긴다. 산출물은 입력과 같은 날짜 폴더의
merged.json이다.

소형 테마 제외는 종목 검증(stocks 대조) 뒤에 한다. stocks 에는 수집 대상(KRX300·KOSDAQ150)만
있으므로 크롤링한 종목이 많아도 그중 수집 대상이 MIN_THEME_STOCKS(3)개 미만이면 테마를 받지 않는다.
추출 단계의 drop_small_themes 는 크롤링 종목 수 기준이라 이것을 대신하지 못한다.

대형 테마 제외도 같은 자리다. 수집 대상 종목이 MAX_THEME_STOCKS(40)개 이상이면 지수 구성 종목처럼
테마로서 변별력이 없어 받지 않는다 (drop_large_themes).
"""

from __future__ import annotations

from pathlib import Path

from pipelines.common.clients.postgres import connection
from pipelines.common.logging import get_logger
from pipelines.stocks.repositories.stocks import select_stock_names
from pipelines.themes.repositories.themes import select_existing_themes
from pipelines.themes.snapshots import read_snapshot, write_snapshot
from pipelines.themes.transformers.filters import (
    drop_large_themes,
    drop_small_themes,
    filter_stocks,
)
from pipelines.themes.transformers.merger import merge_batch, merge_existing

logger = get_logger(__name__)


def merge_themes(source_paths: list[str]) -> str:
    """source_paths 순서가 소스 우선순위다. 중복 테마는 먼저 온 쪽이 남는다."""
    themes = [theme for path in source_paths for theme in read_snapshot(path)]
    tickers = sorted({s.ticker for t in themes for s in t.stocks})

    with connection() as conn:
        stock_names = select_stock_names(conn, tickers)
        existing = select_existing_themes(conn)

    merged = drop_large_themes(
        drop_small_themes(merge_existing(merge_batch(filter_stocks(themes, stock_names)), existing))
    )

    path = write_snapshot(merged, Path(source_paths[0]).parent / "merged.json")
    logger.info("테마 병합: 입력 %d → %d개 → %s", len(themes), len(merged), path)
    return str(path)
