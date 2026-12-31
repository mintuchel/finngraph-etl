from __future__ import annotations

from dataclasses import replace

from pipelines.common.clients.http import Blocked, HttpClient
from pipelines.common.failures import NonRetryableError, check_failure_rate
from pipelines.common.logging import get_logger
from pipelines.themes.extractors.naver import fetch_theme_info, fetch_theme_list, fetch_theme_stocks
from pipelines.themes.jobs.theme_chunks import output_path, write_chunks
from pipelines.themes.models import Theme
from pipelines.themes.snapshots import read_snapshot, write_snapshot
from pipelines.themes.transformers.filters import drop_small_themes
from pipelines.themes.transformers.naver import parse_description, parse_stocks, parse_theme_list

logger = get_logger(__name__)

PROGRESS_EVERY = 10


def list_chunks() -> list[str]:
    """네이버 테마 목록을 받아 청크 파일로 나누고 경로 목록을 돌려준다."""
    with HttpClient() as client:
        listed = parse_theme_list(fetch_theme_list(client))
    paths = write_chunks(listed, "naver")
    logger.info("네이버 테마 목록: %d개 → 청크 %d개", len(listed), len(paths))
    return paths


def extract_naver_themes(chunk_path: str) -> str:
    """청크의 테마마다 설명·편입 종목을 받아 받는 즉시 파일에 쓰고 경로를 돌려준다.

    차단이든 다른 예외든 중간에 멈춰도 그 전 테마는 파일에 남는다. Airflow retry는 이 청크를
    처음부터 다시 받아 덮어쓴다. 종목 수가 적은 테마는 마지막에 걸러낸다.
    """
    listed = read_snapshot(chunk_path)
    path = output_path(chunk_path)
    logger.info("네이버 테마 수집 시작: 대상 %d (%s)", len(listed), chunk_path)

    themes: list[Theme] = []
    failed = empty = 0
    with HttpClient() as client:
        for i, theme in enumerate(listed, 1):
            code = theme.source_theme_id
            try:
                description = parse_description(fetch_theme_info(client, code))
                stocks = parse_stocks(fetch_theme_stocks(client, code))
            except (Blocked, NonRetryableError):
                raise
            except Exception as exc:
                failed += 1
                logger.warning("네이버 테마 수집 실패 %s(%s): %r", theme.name, code, exc)
                continue
            if not stocks:
                empty += 1
                logger.info("편입 종목 없음 %s(%s)", theme.name, code)
            themes.append(replace(theme, description=description, stocks=stocks))
            write_snapshot(themes, path)
            if i % PROGRESS_EVERY == 0 or i == len(listed):
                logger.info(
                    "진행 %d/%d: 수집 %d, 종목 없음 %d, 실패 %d",
                    i,
                    len(listed),
                    len(themes),
                    empty,
                    failed,
                )

    kept = drop_small_themes(themes)
    write_snapshot(kept, path)
    logger.info(
        "네이버 테마: 대상 %d, 수집 %d, 소형 제외 %d, 종목 없음 %d, 실패 %d → %s",
        len(listed),
        len(kept),
        len(themes) - len(kept),
        empty,
        failed,
        path,
    )
    check_failure_rate(failed, len(listed))
    return str(path)
