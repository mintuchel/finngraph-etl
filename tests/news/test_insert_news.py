"""insert_news 가 수집 단계에서 정제한 값을 그대로 저장하는지 본다 (DB 없이)."""

from __future__ import annotations

import pytest

from pipelines.news.repositories.news import insert_news


class FakeConn:
    def __init__(self):
        self.params = None

    def execute(self, sql, params):
        self.params = params
        return self

    def fetchone(self):
        return (1,)


def _item(**overrides) -> dict:
    return {
        "title": "삼성전자, HBM 공급 계약",
        "link": "https://n.test/1",
        "originallink": "",
        "_text": "삼성전자가 HBM 을 공급한다.",
        "pubDate": "Tue, 27 Oct 2026 09:46:00 +0900",
    } | overrides


def test_stores_title_and_body_without_cleaning_again():
    conn = FakeConn()
    body = "삼성전자가 [HBM4] 를 공급한다."

    assert insert_news(conn, _item(_text=body)) == {"id": 1, "action": "inserted"}
    assert conn.params["title"] == "삼성전자, HBM 공급 계약"
    assert conn.params["body"] == body


@pytest.mark.parametrize("field", ["title", "link", "_text", "pubDate"])
@pytest.mark.parametrize("value", [None, "", "  "])
def test_rejects_blank_fields(field, value):
    with pytest.raises(ValueError):
        insert_news(FakeConn(), _item(**{field: value}))
