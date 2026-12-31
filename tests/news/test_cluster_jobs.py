"""클러스터 job 단위 테스트. 저장소는 메모리 대역, LLM 은 가짜다. Kiwi 토큰화는 실제로 돈다."""

from __future__ import annotations

from contextlib import contextmanager
from datetime import datetime, timedelta

import pytest

import pipelines.news.jobs.assign_clusters as assign_job
import pipelines.news.jobs.promote_clusters as promote_job
import pipelines.news.jobs.rebuild_idf as rebuild_job
import pipelines.news.jobs.summarize_articles as summarize_job
import pipelines.news.jobs.vectorize_articles as vectorize_job
from pipelines.common import config
from pipelines.common.failures import FailureRateExceeded
from pipelines.common.timezone import SEOUL_TIMEZONE
from pipelines.news.clustering.document import FIELDS
from pipelines.news.clustering.online import ClusterSeed
from pipelines.news.clustering.vectorize import IdfTable
from pipelines.news.transformers import summarizer

T0 = datetime(2026, 9, 9, 10, tzinfo=SEOUL_TIMEZONE)
TITLE = "엘앤에프, 삼성SDI에 양극재 공급 계약"
BODY = "엘앤에프가 삼성SDI에 양극재를 공급한다. 원료는 포스코퓨처엠이 댄다. " * 10


class FakeStore:
    def __init__(self):
        self.news: dict[int, dict] = {}
        self.clusters: dict[int, dict] = {}
        self.fail_vectorize_ids: set[int] = set()
        self.fail_assign_ids: set[int] = set()
        self.rebuilt_since: datetime | None = None

    def add(self, title=TITLE, body=BODY, published_at=T0, stock_ids=(1,)) -> int:
        news_id = 1000 + len(self.news)
        self.news[news_id] = {
            "title": title,
            "body": body,
            "stock_ids": list(stock_ids),
            "published_at": published_at,
            "term_weights": None,
            "cluster_id": None,
            "score": None,
            "features": None,
            "summary": None,
        }
        return news_id

    def select_unvectorized(self, conn):
        return [
            {"_news_id": i, "title": n["title"], "body": n["body"], "stock_ids": n["stock_ids"]}
            for i, n in sorted(self.news.items())
            if n["term_weights"] is None
        ]

    def update_term_weights(self, conn, news_id, term_weights):
        if news_id in self.fail_vectorize_ids:
            raise RuntimeError("boom")
        self.news[news_id]["term_weights"] = term_weights

    def select_unclustered(self, conn):
        ids = sorted(
            (
                i
                for i, n in self.news.items()
                if n["cluster_id"] is None and n["term_weights"] is not None
            ),
            key=lambda i: (self.news[i]["published_at"], i),
        )
        return [
            {
                "_news_id": i,
                "title": self.news[i]["title"],
                "term_weights": self.news[i]["term_weights"],
                "published_at": self.news[i]["published_at"],
            }
            for i in ids
        ]

    def assign_news(self, conn, news_id, cluster_id, score, features):
        if news_id in self.fail_assign_ids:
            raise RuntimeError("boom")
        self.news[news_id].update(cluster_id=cluster_id, score=score, features=features)

    def select_cluster_members(self, conn, cluster_ids):
        return {
            c: [
                {
                    "_news_id": i,
                    "title": n["title"],
                    "term_weights": n["term_weights"],
                    "body_length": len(n["body"]),
                    "published_at": n["published_at"],
                }
                for i, n in sorted(self.news.items())
                if n["cluster_id"] == c
            ]
            for c in cluster_ids
        }

    def select_cluster_headlines(self, conn, cluster_ids, limit):
        return {
            c: [(m["title"], m["published_at"]) for m in members[:limit]]
            for c, members in self.select_cluster_members(conn, cluster_ids).items()
        }

    def select_unsummarized(self, conn, promote_size):
        return [
            {
                "_news_id": c["representative"],
                "title": self.news[c["representative"]]["title"],
                "_text": BODY,
                "_published_at": T0,
            }
            for c in self.clusters.values()
            if c["representative"]
            and c["article_count"] >= promote_size
            and self.news[c["representative"]]["summary"] is None
        ]

    def update_summary(self, conn, news_id, summary, points):
        self.news[news_id]["summary"] = summary

    def load_idf_tables(self, conn, fields=FIELDS):
        return {field: IdfTable() for field in fields}

    def rebuild_idf_tables(self, conn, since):
        self.rebuilt_since = since
        return {"terms": 0, "documents": 0}

    def select_seeds(self, conn, since, first_since):
        return [
            ClusterSeed(
                cid,
                {f: dict(t) for f, t in c["centroids"].items()},
                c["article_count"],
                c["first"],
                c["mean"],
                c["last"],
                documents=[
                    n["term_weights"]
                    for _, n in sorted(self.news.items())
                    if n["cluster_id"] == cid and n["term_weights"] is not None
                ],
            )
            for cid, c in self.clusters.items()
            if c["last"] >= since and c["first"] >= first_since
        ]

    def insert_cluster(self, conn, **kw):
        cid = len(self.clusters) + 1
        self.clusters[cid] = {
            "centroids": kw["centroids"],
            "article_count": kw["article_count"],
            "keywords": kw["keywords"],
            "first": kw["first_published_at"],
            "mean": kw["mean_published_at"],
            "last": kw["last_published_at"],
            "representative": None,
            "title": None,
        }
        return cid

    def update_cluster(self, conn, cid, **kw):
        c = self.clusters[cid]
        c.update(
            centroids=kw["centroids"],
            article_count=kw["article_count"],
            keywords=kw["keywords"],
            first=min(c["first"], kw["first_published_at"]),
            mean=kw["mean_published_at"],
            last=max(c["last"], kw["last_published_at"]),
        )

    def select_promotable(self, conn, promote_size, since):
        return [
            c
            for c, v in self.clusters.items()
            if v["representative"] is None and v["article_count"] >= promote_size
        ]

    def set_representative(self, conn, cid, news_id):
        if self.clusters[cid]["representative"] is not None:
            return False
        self.clusters[cid]["representative"] = news_id
        return True

    def select_untitled(self, conn, promote_size):
        return [
            c
            for c, v in self.clusters.items()
            if v["representative"] is not None and v["title"] is None
        ]

    def update_title(self, conn, cid, title):
        self.clusters[cid]["title"] = title

    def count_pending_triples(self, conn, promote_size):
        return sum(1 for v in self.clusters.values() if v["representative"] is not None)


@pytest.fixture
def store(monkeypatch):
    monkeypatch.setenv("NEWS_CLUSTER_PROMOTE_SIZE", "3")
    config.get_settings.cache_clear()
    store = FakeStore()

    class FakeConn:
        @contextmanager
        def transaction(self):
            yield

    @contextmanager
    def fake_connection():
        yield FakeConn()

    for module in (vectorize_job, rebuild_job, assign_job, promote_job, summarize_job):
        monkeypatch.setattr(module, "connection", fake_connection)
        for name in dir(store):
            if hasattr(module, name) and not name.startswith("_"):
                monkeypatch.setattr(module, name, getattr(store, name))
    yield store
    config.get_settings.cache_clear()


def test_vectorize_fails_task_but_keeps_successes(store):
    good = store.add(stock_ids=(7, 3))
    bad = store.add(title="삼성전자 실적 발표", body="삼성전자가 실적을 발표했다. " * 10)
    store.fail_vectorize_ids.add(bad)

    with pytest.raises(FailureRateExceeded):
        vectorize_job.vectorize_articles()

    weights = store.news[good]["term_weights"]
    assert set(weights) == {"title", "body", "entities"}
    assert weights["title"]["삼성sdi"] > 0 and weights["body"]["삼성sdi"] > 0
    assert weights["entities"] == {"3": 1.0, "7": 1.0}
    assert store.news[bad]["term_weights"] is None
    store.fail_vectorize_ids.clear()
    assert vectorize_job.vectorize_articles() == {
        "vectorized": 1,
        "failed": 0,
    }


def test_vectorize_passes_at_ten_percent(store):
    ids = [store.add() for _ in range(10)]
    store.fail_vectorize_ids.add(ids[0])

    assert vectorize_job.vectorize_articles() == {"vectorized": 9, "failed": 1}


def test_rebuild_idf_uses_idf_days(store, monkeypatch):
    monkeypatch.setenv("NEWS_CLUSTER_IDF_DAYS", "30")
    config.get_settings.cache_clear()

    assert rebuild_job.rebuild_idf() == {"terms": 0, "documents": 0}

    age = datetime.now(SEOUL_TIMEZONE) - store.rebuilt_since
    assert timedelta(days=29, hours=23) < age < timedelta(days=30, minutes=5)


def test_assign_skips_articles_that_are_not_vectorized(store):
    store.add()
    assert assign_job.assign_clusters() == {"articles": 0, "created": 0, "updated": 0, "failed": 0}


def test_assign_creates_and_joins_clusters_across_runs(store):
    store.add()
    store.add(published_at=T0 + timedelta(hours=1))
    store.add(title="삼성전자 실적 발표", body="삼성전자가 실적을 발표했다. " * 10, stock_ids=(2,))
    vectorize_job.vectorize_articles()
    first = assign_job.assign_clusters()
    late = store.add(published_at=T0 + timedelta(days=1))
    vectorize_job.vectorize_articles()
    second = assign_job.assign_clusters()

    assert (first["articles"], first["created"], first["updated"], first["failed"]) == (3, 2, 0, 0)
    assert (second["articles"], second["created"], second["updated"]) == (1, 0, 1)
    assert store.clusters[1]["article_count"] == 3 and store.news[late]["cluster_id"] == 1
    assert store.news[1000]["score"] is None and store.news[1000]["features"] is None
    assert store.news[late]["score"] > 1.0
    assert set(store.news[late]["features"]) == {
        "title",
        "body",
        "all",
        "entities",
        "last",
        "mean",
        "first",
    }
    assert set(store.clusters[1]["centroids"]) == {"title", "body", "entities"}
    assert store.clusters[1]["centroids"]["entities"] == {"1": 3.0}
    assert "삼성sdi" in store.clusters[1]["keywords"] and len(store.clusters[1]["keywords"]) <= 6
    assert store.clusters[1]["last"] == T0 + timedelta(days=1)


def test_assign_fails_task_but_keeps_other_clusters(store):
    a = store.add()
    b = store.add(
        title="삼성전자 실적 발표", body="삼성전자가 실적을 발표했다. " * 10, stock_ids=(2,)
    )
    store.fail_assign_ids.add(a)
    vectorize_job.vectorize_articles()

    with pytest.raises(FailureRateExceeded):
        assign_job.assign_clusters()

    assert store.news[a]["cluster_id"] is None
    assert store.news[b]["cluster_id"] is not None


def _three_member_cluster(store):
    for hour in range(3):
        store.add(published_at=T0 + timedelta(hours=hour))
    vectorize_job.vectorize_articles()
    assign_job.assign_clusters()


def test_promote_picks_representative_titles_and_counts_pending(store, monkeypatch):
    _three_member_cluster(store)
    titles_seen = []

    def fake_title(clusters, max_concurrency, max_chars):
        titles_seen.append({c: len(h) for c, h in clusters.items()})
        return {c: "양극재 공급 계약" for c in clusters}

    monkeypatch.setattr(promote_job, "title_clusters", fake_title)

    result = promote_job.promote_clusters()

    assert result == {"promoted": 1, "titled": 1, "pending_triples": 1}
    assert (
        store.clusters[1]["representative"] in store.news
        and store.clusters[1]["title"] == "양극재 공급 계약"
    )
    assert titles_seen == [{1: 3}]


def test_promote_fails_task_when_titles_fail_but_keeps_promotion(store, monkeypatch):
    _three_member_cluster(store)
    monkeypatch.setattr(
        promote_job, "title_clusters", lambda clusters, max_concurrency, max_chars: {}
    )

    with pytest.raises(FailureRateExceeded):
        promote_job.promote_clusters()

    assert store.clusters[1]["representative"] in store.news
    assert store.clusters[1]["title"] is None
    assert promote_job.pending_triples() == 1


def test_promote_does_not_count_unpickable_clusters(store, monkeypatch):
    _three_member_cluster(store)
    monkeypatch.setattr(promote_job, "pick_representative", lambda *args: None)
    monkeypatch.setattr(
        promote_job, "title_clusters", lambda clusters, max_concurrency, max_chars: {}
    )

    assert promote_job.promote_clusters() == {"promoted": 0, "titled": 0, "pending_triples": 0}


def test_promote_fails_task_when_recording_fails(store, monkeypatch):
    _three_member_cluster(store)

    def boom(conn, cluster_id, news_id):
        raise RuntimeError("boom")

    monkeypatch.setattr(promote_job, "set_representative", boom)

    with pytest.raises(FailureRateExceeded):
        promote_job.promote_clusters()


def _second_cluster(store):
    for hour in range(3):
        store.add(
            title="삼성전자 실적 발표",
            body="삼성전자가 실적을 발표했다. " * 10,
            published_at=T0 + timedelta(hours=hour),
            stock_ids=(2,),
        )
    vectorize_job.vectorize_articles()
    assign_job.assign_clusters()


def test_promote_titles_clusters_even_when_recording_fails(store, monkeypatch):
    _three_member_cluster(store)
    _second_cluster(store)
    record = store.set_representative

    def record_or_fail(conn, cluster_id, news_id):
        if cluster_id == 2:
            raise RuntimeError("boom")
        return record(conn, cluster_id, news_id)

    monkeypatch.setattr(promote_job, "set_representative", record_or_fail)
    monkeypatch.setattr(
        promote_job, "title_clusters", lambda clusters, **kwargs: {c: "제목" for c in clusters}
    )

    with pytest.raises(FailureRateExceeded):
        promote_job.promote_clusters()

    assert store.clusters[1]["title"] == "제목"
    assert store.clusters[2]["representative"] is None


def test_promote_does_not_count_clusters_without_title_input(store, monkeypatch):
    _three_member_cluster(store)
    monkeypatch.setattr(
        promote_job,
        "select_cluster_headlines",
        lambda conn, ids, limit: {c: [("  ", T0)] for c in ids},
    )
    monkeypatch.setattr(promote_job, "title_clusters", lambda clusters, **kwargs: {})

    assert promote_job.promote_clusters() == {"promoted": 1, "titled": 0, "pending_triples": 1}


def test_summarize_saves_valid_summaries_only(store, monkeypatch):
    _three_member_cluster(store)
    monkeypatch.setattr(
        promote_job, "title_clusters", lambda clusters, **kwargs: {c: "제목" for c in clusters}
    )
    promote_job.promote_clusters()

    async def fake_summarizer(text):
        return summarizer.NewsSummary(
            summary="양극재를 공급해요.",
            key_points=[
                summarizer.KeyPoint(kind="CHANGE", text="공급해요."),
                summarizer.KeyPoint(kind="AFFECTED", text="삼성SDI예요."),
            ],
        )

    monkeypatch.setattr(summarizer, "get_article_summarizer", lambda max_tokens: fake_summarizer)

    assert summarize_job.summarize_articles() == {"fetched": 1, "summarized": 1, "saved": 1}
    assert summarize_job.summarize_articles() == {"fetched": 0, "summarized": 0, "saved": 0}


def test_summarize_fails_task_when_summaries_fail(store, monkeypatch):
    _three_member_cluster(store)
    monkeypatch.setattr(
        promote_job, "title_clusters", lambda clusters, **kwargs: {c: "제목" for c in clusters}
    )
    promote_job.promote_clusters()

    async def failing_summarizer(text):
        raise RuntimeError("llm down")

    monkeypatch.setattr(summarizer, "get_article_summarizer", lambda max_tokens: failing_summarizer)

    with pytest.raises(FailureRateExceeded):
        summarize_job.summarize_articles()
    assert all(n["summary"] is None for n in store.news.values())


def test_summarize_passes_with_nothing_to_do(store):
    assert summarize_job.summarize_articles() == {"fetched": 0, "summarized": 0, "saved": 0}


def test_summarize_fails_task_but_keeps_successes(store, monkeypatch):
    _three_member_cluster(store)
    _second_cluster(store)
    monkeypatch.setattr(
        promote_job, "title_clusters", lambda clusters, **kwargs: {c: "제목" for c in clusters}
    )
    promote_job.promote_clusters()

    async def flaky_summarizer(text):
        if "삼성전자 실적 발표" in text:
            raise RuntimeError("llm down")
        return summarizer.NewsSummary(
            summary="양극재를 공급해요.",
            key_points=[
                summarizer.KeyPoint(kind="CHANGE", text="공급해요."),
                summarizer.KeyPoint(kind="AFFECTED", text="삼성SDI예요."),
            ],
        )

    monkeypatch.setattr(summarizer, "get_article_summarizer", lambda max_tokens: flaky_summarizer)

    with pytest.raises(FailureRateExceeded):
        summarize_job.summarize_articles()

    assert store.news[store.clusters[1]["representative"]]["summary"] == "양극재를 공급해요."
    assert store.news[store.clusters[2]["representative"]]["summary"] is None
