"""그래프 동기화 테스트의 공용 상수와 Postgres 행 만들기 헬퍼.

Neo4j 쪽 id 는 9_000_001 부터 쓴다 — 로컬 그래프의 실제 노드와 겹치지 않는다.
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from zoneinfo import ZoneInfo

RUN1 = datetime(2026, 11, 17, 0, 0, tzinfo=UTC)
RUN2 = RUN1 + timedelta(hours=1)
STOCK = {
    "stock_id": 9000001,
    "ticker": "T90001",
    "name": "테스트A",
    "exchange": "KOSPI",
    "is_krx100": True,
    "is_krx300": True,
    "is_kosdaq150": False,
}
SEOUL_9AM = datetime(2026, 11, 10, 9, 0, tzinfo=ZoneInfo("Asia/Seoul"))
EVENT = {
    "cluster_id": 9000001,
    "title": "사건",
    "first_published_at": SEOUL_9AM,
    "last_published_at": SEOUL_9AM,
    "article_count": 3,
}


def make_stock(conn, ticker: str, name: str = "테스트") -> int:
    return conn.execute(
        "INSERT INTO stocks (name, ticker, exchange) VALUES (%s, %s, 'KOSPI') RETURNING id",
        (name, ticker),
    ).fetchone()[0]


def _article(conn, link: str, cluster_id: int | None, links: dict[int, str] | None) -> int:
    news_id = conn.execute(
        "INSERT INTO news (title, body, link, cluster_id, published_at)"
        " VALUES ('t', '본문', %s, %s, now()) RETURNING id",
        (link, cluster_id),
    ).fetchone()[0]
    for stock_id, link_type in (links or {}).items():
        conn.execute(
            "INSERT INTO news_stocks (news_id, stock_id, type) VALUES (%s, %s, %s)",
            (news_id, stock_id, link_type),
        )
    return news_id


def make_event(
    conn, link: str, *, title: str | None = "사건", links: dict[int, str] | None = None
) -> tuple[int, int]:
    """대표 기사 하나와 article_count=3 인 승격 클러스터. (cluster_id, news_id)"""
    news_id = _article(conn, link, None, links)
    cluster_id = conn.execute(
        "INSERT INTO news_clusters (representative_id, title, article_count,"
        " first_published_at, mean_published_at, last_published_at)"
        " VALUES (%s, %s, 3, now(), now(), now()) RETURNING id",
        (news_id, title),
    ).fetchone()[0]
    conn.execute("UPDATE news SET cluster_id = %s WHERE id = %s", (cluster_id, news_id))
    return cluster_id, news_id


def add_article(conn, cluster_id: int, link: str, links: dict[int, str]) -> int:
    """같은 클러스터에 기사 하나 더."""
    return _article(conn, link, cluster_id, links)


def make_triple(
    conn,
    cluster_id: int,
    news_id: int,
    subject: int,
    relation: str,
    obj: int,
    *,
    tense: str = "past_or_present_fact",
    mentioned_at: date = date(2026, 11, 1),
) -> int:
    return conn.execute(
        "INSERT INTO news_triples (cluster_id, news_id, subject_stock_id, relation,"
        " object_stock_id, tense, evidence, mentioned_at)"
        " VALUES (%s, %s, %s, %s, %s, %s, 'e', %s) RETURNING id",
        (cluster_id, news_id, subject, relation, obj, tense, mentioned_at),
    ).fetchone()[0]


class FakeTx:
    """Neo4j 트랜잭션 대역. 실제 드라이버처럼 예외로 블록을 나가면 롤백, 그냥 나가면 커밋이다."""

    def __init__(self, calls: list[str]):
        self._calls = calls
        self._committed = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, *exc):
        if exc_type is not None:
            self._calls.append("rollback")
        elif not self._committed:
            self.commit()
        return False

    def commit(self):
        self._committed = True
        self._calls.append("commit")


def patch_io(monkeypatch, job) -> list[str]:
    """job 모듈의 session·connection 을 가짜로 바꾸고, 호출 이름이 쌓이는 리스트를 돌려준다."""
    from contextlib import contextmanager

    calls: list[str] = []

    class Session:
        def begin_transaction(self):
            return FakeTx(calls)

    @contextmanager
    def fake_session():
        yield Session()

    @contextmanager
    def fake_connection():
        yield object()

    monkeypatch.setattr(job, "session", fake_session)
    monkeypatch.setattr(job, "connection", fake_connection)
    return calls


def recorder(calls: list[str], name: str, result=None):
    """불리면 calls 에 name 을 남기고 result(호출 가능하면 인자를 넘겨 부른 값)를 돌려주는 대역."""

    def fake(*args, **kwargs):
        calls.append(name)
        return result(*args, **kwargs) if callable(result) else result

    return fake
