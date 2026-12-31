"""본문 수집(fetch_article_body) 병렬 처리·제목 복원 테스트."""

from __future__ import annotations

import threading
import time

from pipelines.news.cleaning.body import clean_article_body
from pipelines.news.extractors import text_fetcher as tf
from pipelines.news.extractors.article_html import ArticlePage


def _body(label: str) -> str:
    """품질 판정(문장 2개 이상·100자 이상)을 통과하는 가짜 본문."""
    return f"{label} 엘앤에프가 삼성SDI에 양극재를 공급한다. 원료는 포스코퓨처엠이 댄다. " * 3


def _items(n: int) -> list[dict]:
    return [
        {"title": f"기사 {i}", "link": f"https://news.example.com/{i}", "originallink": ""}
        for i in range(n)
    ]


def test_fetch_article_body_runs_in_parallel_and_keeps_order(monkeypatch):
    monkeypatch.setenv("NEWS_BODY_FETCH_WORKERS", "4")
    tf.get_settings.cache_clear()

    active = 0
    peak = 0
    lock = threading.Lock()

    def fake_fetch(url: str) -> ArticlePage:
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        time.sleep(0.05)
        with lock:
            active -= 1
        return ArticlePage(_body(f"본문 {url.rsplit('/', 1)[-1]}"))

    monkeypatch.setattr(tf, "fetch_article_page", fake_fetch)

    started = time.monotonic()
    result = tf.fetch_article_body(_items(8))
    elapsed = time.monotonic() - started

    assert [item["title"] for item in result] == [f"기사 {i}" for i in range(8)]
    assert all(item["_text"].startswith(f"본문 {i}") for i, item in enumerate(result))
    assert peak > 1
    assert elapsed < 8 * 0.05


def test_fetch_article_body_marks_failed_items_without_dropping(monkeypatch):
    monkeypatch.setenv("NEWS_BODY_FETCH_WORKERS", "2")
    tf.get_settings.cache_clear()

    def fake_fetch(url: str) -> ArticlePage:
        return ArticlePage("" if url.endswith("/1") else _body("본문"))

    monkeypatch.setattr(tf, "fetch_article_page", fake_fetch)

    result = tf.fetch_article_body(_items(3))

    assert len(result) == 3
    assert result[0]["_text"]
    assert result[1]["_text"] == ""
    assert result[1]["_body_rejected"] == ""
    assert result[2]["_text"]


def test_fetch_article_body_restores_truncated_title_from_page(monkeypatch):
    tf.get_settings.cache_clear()

    def fake_fetch(url: str) -> ArticlePage:
        return ArticlePage(_body("본문"), "[특징주] 삼성전자, HBM4 엔비디아 공급 본격화 - 한국경제")

    monkeypatch.setattr(tf, "fetch_article_page", fake_fetch)

    items = _items(2)
    items[0]["title"] = "삼성전자, HBM4 엔비디아 공급..."

    result = tf.fetch_article_body(items)

    assert result[0]["title"] == "삼성전자, HBM4 엔비디아 공급 본격화"
    assert result[1]["title"] == "기사 1"


SENTV_BOILERPLATE = (
    "[ⓒ 서울경제TV(www.sentv.co.kr), 무단 전재 및 재배포 금지]\ndrizzle@sedaily.com\n02) 3153-2610\n"
    "이 기자의 기사를 구독하시려면 구독 신청 버튼을 눌러주세요.\n생명보험사회공헌委, 금융교육 뮤지컬 ‘프렌즈’ 전국 순회중"
)
REAL_BODY = (
    "스카이랩스가 대웅제약에 반지형 산소포화도 측정기 ‘카트 오투(CART O2)’를 49억원 규모로 공급한다. "
    "스카이랩스는 대웅제약과 카트 오투 공급계약을 맺고 올해 하반기 49억원 규모의 초도 물량을 공급한다고 1일 밝혔다. "
    "스카이랩스의 올해 상반기 매출은 49억2200만원으로, 이번 초도 공급액은 상반기 전체 매출의 약 99.6%에 해당한다."
)
HEADLINE_LIST = "\n".join(
    [
        "제넥신, 모더나發 훈풍 속 42억 기술료 청구에 17% 급등",
        "코미코, 액면분할 후 거래 재개 첫날 주가 급등…장중 상한가 ‘터치’",
        "아이에스동서, 기존 자사주 46만주 소각·100억 추가 매입에 주가 강세",
        "KCC, 특별배당·자사주 소각 기대에 주가 8% 급등",
    ]
)


def test_fetch_article_body_rejects_boilerplate_and_tries_original_link(monkeypatch):
    """네이버 링크 본문이 구독 안내뿐이면 언론사 원문 링크를 시도하고, 둘 다 기사가 아니면 거른 이유를 남긴다."""
    tf.get_settings.cache_clear()

    def fake_fetch(url: str) -> ArticlePage:
        return ArticlePage(REAL_BODY if url.endswith("/orig") else SENTV_BOILERPLATE)

    monkeypatch.setattr(tf, "fetch_article_page", fake_fetch)

    item = {
        "title": "스카이랩스, 대웅제약에 카트 오투 공급",
        "link": "https://n/1",
        "originallink": "https://p/orig",
    }
    only_junk = {
        "title": "유진기업 안전 점검",
        "link": "https://n/2",
        "originallink": "https://p/2",
    }
    result = tf.fetch_article_body([item, only_junk])

    assert result[0]["_text"].startswith("스카이랩스가 대웅제약에")
    assert result[0]["_body_rejected"] == ""
    assert result[1]["_text"] == ""
    assert result[1]["_body_rejected"] in ("too_short", "few_sentences")


def test_fetch_article_body_rejects_preset_text_that_is_not_an_article(monkeypatch):
    tf.get_settings.cache_clear()
    monkeypatch.setattr(tf, "fetch_article_page", lambda url: ArticlePage(_body("원문")))

    item = {"title": "기사", "link": "https://n/1", "originallink": "", "_text": HEADLINE_LIST}
    result = tf.fetch_article_body([item])

    assert result[0]["_text"].startswith("원문")


def _page(html: str) -> ArticlePage:
    class FakeClient:
        def get_text(self, url: str) -> str:
            return html

    tf._thread_local.client = FakeClient()
    try:
        return tf.fetch_article_page("https://press.example.com/a")
    finally:
        tf._thread_local.client = None


def test_fetch_article_page_skips_related_news_article_tag_for_site_body_container():
    """news2day: <article> 는 관련기사 목록이고 본문은 .view_con 에 있다."""
    html = (
        f"<div class='view_con'>{REAL_BODY}</div>"
        f"<article class='related_news'>{HEADLINE_LIST}</article>"
    )
    assert _page(html).text.startswith("스카이랩스가 대웅제약에")
    html = f"<article class='related_news'>{HEADLINE_LIST}</article><p>{REAL_BODY}</p>"
    assert _page(html).text.startswith("스카이랩스가 대웅제약에")


def test_fetch_article_page_reads_sentv_and_medigate_containers_instead_of_paragraphs():
    sentv = f"<div id='newsView' class='edit-txt'>{REAL_BODY}</div>" + "".join(
        f"<p>{line}</p>" for line in SENTV_BOILERPLATE.split("\n")
    )
    medigate = (
        "<p>기사입력시간 26.06.10 18:46</p><p>최종 업데이트 26.06.10 18:46</p>"
        "<p>SK바이오사이언스, 美 CDC 손잡고 로타바이러스 백신 개발</p>"
        f"<div class='contwrap'><div class='contarea'><div>{REAL_BODY}</div></div></div>"
    )
    assert _page(sentv).text.startswith("스카이랩스가 대웅제약에")
    medigate_lines = clean_article_body(_page(medigate).text).split("\n")
    assert not any("기사입력시간" in line or "최종 업데이트" in line for line in medigate_lines)
    assert any(line.startswith("스카이랩스가 대웅제약에") for line in medigate_lines)


def test_boilerplate_only_pages_are_rejected(monkeypatch):
    tf.get_settings.cache_clear()
    pages = [
        "".join(f"<p>{line}</p>" for line in SENTV_BOILERPLATE.split("\n")),
        f"<article>{HEADLINE_LIST}</article>",
    ]
    for page in [_page(html) for html in pages]:
        monkeypatch.setattr(tf, "fetch_article_page", lambda url, page=page: page)
        assert tf.fetch_article_body(_items(1))[0]["_text"] == ""


def test_fetch_article_body_keeps_author_and_publisher(monkeypatch):
    tf.get_settings.cache_clear()
    page = ArticlePage(_body("본문"), "제목", "이수민", "KPI뉴스")
    monkeypatch.setattr(tf, "fetch_article_page", lambda url: page)

    item = tf.fetch_article_body(_items(1))[0]
    assert (item["_author"], item["_publisher"]) == ("이수민", "KPI뉴스")


def _client_raising(error):
    class FakeClient:
        def get_text(self, url: str) -> str:
            raise error

    return FakeClient()


def _http_error(cls, status: int | None):
    error = cls(f"{status} https://press.example.com/a")
    error.status = status
    return error


def _fetch_page_with(error) -> ArticlePage:
    tf._thread_local.client = _client_raising(error)
    try:
        return tf.fetch_article_page("https://press.example.com/a")
    finally:
        tf._thread_local.client = None


def test_fetch_article_page_reports_outages_but_not_deleted_articles():
    import pytest

    from pipelines.common.clients.http import Blocked, HttpError, NotFound
    from pipelines.common.failures import AuthError

    assert _fetch_page_with(_http_error(NotFound, 404)) == ArticlePage()
    assert _fetch_page_with(_http_error(NotFound, 410)) == ArticlePage()
    for error in (
        _http_error(Blocked, 403),
        _http_error(Blocked, 429),
        _http_error(HttpError, 503),
        _http_error(HttpError, 451),
        _http_error(HttpError, None),
        AuthError("401 https://press.example.com/a"),
    ):
        with pytest.raises(tf.FetchOutage):
            _fetch_page_with(error)


def test_fetch_article_body_flags_an_outage_only_when_no_url_gave_a_body(monkeypatch):
    def fake_fetch(url: str) -> ArticlePage:
        if "down" in url:
            raise tf.FetchOutage("503")
        if "gone" in url:
            return ArticlePage()
        return ArticlePage(_body("본문"))

    monkeypatch.setattr(tf, "fetch_article_page", fake_fetch)
    items = [
        {"title": "둘 다 장애", "link": "https://a/down/1", "originallink": "https://b/down/1"},
        {"title": "원문에서 얻음", "link": "https://a/down/2", "originallink": "https://b/ok/2"},
        {"title": "삭제된 기사", "link": "https://a/gone/3", "originallink": "https://b/gone/3"},
        {"title": "삭제 + 장애", "link": "https://a/gone/4", "originallink": "https://b/down/4"},
    ]

    result = tf.fetch_article_body(items)

    assert [bool(item["_text"]) for item in result] == [False, True, False, False]
    assert [item["_fetch_outage"] for item in result] == [True, False, False, True]
