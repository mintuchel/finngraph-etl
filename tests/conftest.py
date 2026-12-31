from __future__ import annotations

import psycopg
import pytest

from pipelines.common.config import get_settings


@pytest.fixture
def db_conn():
    """로컬 ETL DB 커넥션. 테스트가 쓴 행은 끝나면 전부 롤백한다."""
    try:
        conn = psycopg.connect(get_settings().database_url, connect_timeout=3)
    except psycopg.OperationalError:
        pytest.skip("로컬 ETL DB가 필요하다: docker compose up -d db")
    try:
        yield conn
    finally:
        conn.rollback()
        conn.close()


@pytest.fixture
def neo4j_session():
    """로컬 Neo4j 세션(자동 커밋). 스키마 문장처럼 트랜잭션에 넣을 수 없는 것만 이걸로 돌린다."""
    import neo4j.exceptions

    from pipelines.common.clients.neo4j import session

    opened = session()
    try:
        current = opened.__enter__()
        current.run("RETURN 1").consume()
    except (neo4j.exceptions.ServiceUnavailable, neo4j.exceptions.AuthError):
        pytest.skip("로컬 Neo4j 가 필요하다: docker compose up -d neo4j")
    try:
        yield current
    finally:
        opened.__exit__(None, None, None)


@pytest.fixture
def neo4j_tx(neo4j_session):
    """로컬 Neo4j 트랜잭션. 테스트가 쓴 노드·간선은 끝나면 전부 롤백한다."""
    tx = neo4j_session.begin_transaction()
    try:
        yield tx
    finally:
        tx.rollback()
