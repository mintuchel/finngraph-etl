from __future__ import annotations

from contextlib import contextmanager

import pipelines.stocks.jobs.sync_aliases as job
from pipelines.stocks.transformers.aliases import load_aliases

CURATED_ALIASES = load_aliases()


def test_sync_aliases_upserts_csv_rows_for_known_tickers(monkeypatch):
    inserted: list[tuple[int, str, str]] = []

    @contextmanager
    def fake_connection():
        yield object()

    monkeypatch.setattr(job, "connection", fake_connection)
    monkeypatch.setattr(job, "select_all_stock_ids", lambda conn, tickers=None: {"005930": 11})

    def fake_upsert(conn, rows):
        inserted.extend(rows)
        return len(rows)

    monkeypatch.setattr(job, "upsert_aliases", fake_upsert)

    assert job.sync_aliases() == sum(1 for a in CURATED_ALIASES if a.ticker == "005930")
    assert inserted and all(stock_id == 11 for stock_id, _, _ in inserted)
