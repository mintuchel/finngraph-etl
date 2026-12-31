from __future__ import annotations

import json
from pathlib import Path

from pipelines.themes.extractors.naver import fetch_theme_list, fetch_theme_stocks
from pipelines.themes.transformers.naver import parse_description, parse_stocks, parse_theme_list

FIXTURES = Path(__file__).parents[1] / "fixtures" / "naver"


def _load(name: str):
    return json.loads((FIXTURES / name).read_text(encoding="utf-8"))


def test_parse_theme_list_skips_blacklist_and_duplicates():
    items = _load("theme_list_page1.json")["items"] + _load("theme_list_page2.json")["items"]
    items.append({"code": "362", "name": "자율주행차"})
    items.append({"code": None, "name": "코드 없음"})
    items.append({"code": "999", "name": "  "})

    themes = parse_theme_list(items)

    names = [t.name for t in themes]
    assert "S7(삼성전자/SK하이닉스 등)" not in names
    assert names.count("자율주행차") == 1
    assert names == [
        "코리아 밸류업 지수(Korea Value-up Index)",
        "자율주행차",
        "아이폰",
        "온디바이스 AI",
        "IT 대표주",
    ]
    assert all(t.sources == ("naver",) for t in themes)
    assert themes[1].source_theme_id == 362


def test_parse_description_strips_and_defaults_to_empty():
    assert parse_description(_load("theme_info.json")).startswith("한국거래소, 2024년9월24일")
    assert parse_description({"categoryInfo": None}) == ""
    assert parse_description({}) == ""


def test_parse_stocks_maps_sector_description_to_reason():
    rows = _load("theme_stocklist.json")["items"]
    rows.append({"itemCode": "000660", "itemName": "SK하이닉스", "sectorDescription": "중복"})
    rows.append({"itemCode": "111111", "itemName": "사유없음", "sectorDescription": "  "})
    rows.append({"itemCode": "", "itemName": "코드없음"})

    stocks = parse_stocks(rows)

    assert [s.ticker for s in stocks] == ["000660", "005930", "036930", "298040", "111111"]
    assert stocks[0].name == "SK하이닉스"
    assert stocks[0].reason.startswith("SK그룹 계열의")
    assert stocks[-1].reason is None


class _FakeClient:
    """페이지네이션 검증용. (url 끝부분, params)를 기록하고 픽스처를 돌려준다."""

    def __init__(self) -> None:
        self.calls: list[dict] = []

    def get_json(self, url: str, params=None):
        self.calls.append(params or {})
        if url.endswith("/themes"):
            return _load(
                "theme_list_page2.json" if params.get("cursor") else "theme_list_page1.json"
            )
        if url.endswith("/stocklist"):
            items = _load("theme_stocklist.json")["items"]
            if params.get("cursor"):
                return {"hasNext": False, "items": items[2:], "cursor": None}
            return {"hasNext": True, "items": items[:2], "cursor": "Y3Vyc29y"}
        raise AssertionError(url)


def test_fetch_theme_list_follows_cursor_until_has_next_is_false():
    client = _FakeClient()

    items = fetch_theme_list(client)

    assert len(items) == 6
    assert "cursor" not in client.calls[0]
    assert client.calls[1]["cursor"] == _load("theme_list_page1.json")["cursor"]


def test_fetch_theme_list_asks_for_daily_change_rate_ranking_of_100_per_page():
    client = _FakeClient()

    fetch_theme_list(client)

    assert {k: client.calls[0][k] for k in ("sortType", "size", "period")} == {
        "sortType": "changeRate",
        "size": 100,
        "period": "daily",
    }


def test_fetch_theme_stocks_follows_cursor_and_sends_no_market_type():
    client = _FakeClient()

    rows = fetch_theme_stocks(client, 568)

    assert [r["itemCode"] for r in rows] == ["000660", "005930", "036930", "298040"]
    assert client.calls[0] == {"sortType": "tradingValue", "sortDirection": "desc", "size": 100}
    assert client.calls[1] == {**client.calls[0], "cursor": "Y3Vyc29y"}
    assert all("marketType" not in c for c in client.calls)


def test_fetch_theme_stocks_stops_when_a_page_comes_back_empty():
    class _EmptyAfterFirst(_FakeClient):
        def get_json(self, url, params=None):
            self.calls.append(params or {})
            return {"hasNext": True, "items": [], "cursor": "same"}

    client = _EmptyAfterFirst()

    assert fetch_theme_stocks(client, 568) == []
    assert len(client.calls) == 1
