from __future__ import annotations

from pipelines.researches.extractors.naver import (
    DETAIL_URL,
    LIST_URL,
    fetch_recent_researches,
    fetch_research,
    fetch_stock_researches,
)


class _FakeClient:
    def __init__(self, response: dict) -> None:
        self.response = response
        self.calls: list[tuple[str, dict | None]] = []

    def get_json(self, url: str, params: dict | None = None) -> dict:
        self.calls.append((url, params))
        return self.response


def test_fetch_stock_researches_requests_first_page_of_50():
    client = _FakeClient({"items": [{"nid": "1"}], "hasNext": True})

    assert fetch_stock_researches(client, "005930") == [{"nid": "1"}]
    assert client.calls == [(LIST_URL, {"index": "0", "size": "50", "itemCodes": "005930"})]


def test_fetch_recent_researches_omits_item_codes_and_returns_has_next():
    client = _FakeClient({"items": [], "hasNext": False})

    assert fetch_recent_researches(client, 3) == ([], False)
    assert client.calls == [(LIST_URL, {"index": "3", "size": "50"})]


def test_fetch_research_uses_nid_path():
    client = _FakeClient({"nid": "97570"})

    assert fetch_research(client, 97570) == {"nid": "97570"}
    assert client.calls == [(DETAIL_URL.format(nid=97570), None)]
