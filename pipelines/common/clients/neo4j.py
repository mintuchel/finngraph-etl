from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager

import neo4j

from pipelines.common.config import get_settings


@contextmanager
def session() -> Iterator[neo4j.Session]:
    """태스크 단위 세션. 블록을 나오면 세션과 드라이버를 닫는다."""
    settings = get_settings()
    auth = (settings.neo4j_user, settings.neo4j_password.get_secret_value())
    with neo4j.GraphDatabase.driver(settings.neo4j_uri, auth=auth) as driver:
        with driver.session() as opened:
            yield opened
