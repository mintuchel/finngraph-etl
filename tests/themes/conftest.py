from __future__ import annotations

from contextlib import contextmanager

import pytest


@pytest.fixture
def bind_connection(db_conn, monkeypatch):
    """job 모듈의 connection()을 테스트 커넥션으로 바꾼다. 커밋도 close도 하지 않는다 —
    롤백은 db_conn 픽스처가 한다. 대상 모듈은 이미 트랜잭션이 열린 상태여야 한다(설정 INSERT 뒤)."""

    @contextmanager
    def _same():
        yield db_conn

    def bind(*modules):
        for module in modules:
            monkeypatch.setattr(module, "connection", _same)

    return bind
