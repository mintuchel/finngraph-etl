from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import psycopg

from pipelines.common.config import get_settings


@contextmanager
def connection() -> Iterator[psycopg.Connection]:
    """태스크 단위 커넥션. 정상 종료 시 commit, 예외 시 rollback, 항상 close."""
    with psycopg.connect(get_settings().database_url) as conn:
        yield conn
