"""기사 페이지에서 본문·제목·기자명·발행사를 뽑는 테스트. 구조는 실제 페이지에서 줄여 왔다."""

from __future__ import annotations

from pipelines.news.extractors.article_html import ArticlePage, parse_article_page

LEAD = "셀트리온(068270)이 일본에서 유방암·대장암 등 고형암에 이어 혈액암까지 항암제 사업 영역을 확대한다."
SECOND = (
    "셀트리온은 일본 후생노동성으로부터 혈액암 치료제 트룩시마의 품목허가를 획득했다고 28일 밝혔다."
)
THIRD = "트룩시마가 일본에서 품목허가를 받은 것은 유럽연합에서 허가를 획득한 지 약 10년 만이다."

NAVER_PAGE = f"""
<html><head><meta property="og:title" content="셀트리온, 日 항암제시장 확장">
<meta property="og:site_name" content="네이버 뉴스">
<meta property="og:article:author" content="서울경제 | 네이버"></head><body>
<a class="media_end_head_top_logo"><img alt="서울경제"></a>
<article id="dic_area"><strong class="media_end_summary">트룩시마 품목허가 획득<br>현지처방 1위</strong>
<span class="end_photo_org"><img><em class="img_desc">셀트리온 전경. 사진 제공=셀트리온</em></span>
<span stockcode="068270">셀트리온(068270)</span>{LEAD.removeprefix("셀트리온(068270)")}<br><br>
{SECOND}<br><br>{THIRD}</article>
<span class="byline_s">박우인 기자(wipark@sedaily.com)</span>
<p>이 기사는 언론사에서 경제 섹션으로 분류했습니다.</p></body></html>
"""


def test_naver_page_keeps_the_lead_after_a_photo():
    page = parse_article_page(NAVER_PAGE)

    assert page.text.split("\n") == ["트룩시마 품목허가 획득", "현지처방 1위", LEAD, SECOND, THIRD]
    assert page.title == "셀트리온, 日 항암제시장 확장"
    assert page.author == "박우인"
    assert page.publisher == "서울경제"


def test_press_page_keeps_bare_text_around_a_photo():
    page = parse_article_page(
        f"""
        <html><head><meta property="og:title" content="셀트리온 항암제">
        <meta property="og:site_name" content="KPI뉴스">
        <meta name="author" content="이수민 기자"></head><body>
        <nav><a href="/">홈</a><a href="/economy">경제</a></nav>
        <div class="article_txt"><div class="photo"><figure><img><figcaption>본사 전경.</figcaption>
        </figure></div>{LEAD}<br><br>{SECOND}<br><br><p>{THIRD}</p></div>
        <footer>회사 소개</footer></body></html>
        """
    )

    assert page.text.split("\n") == [LEAD, SECOND, THIRD]
    assert page.author == "이수민"
    assert page.publisher == "KPI뉴스"


def test_empty_page():
    assert parse_article_page("  ") == ArticlePage()


def test_marked_article_body_excludes_other_articles_on_the_page():
    """국민일보: 같은 페이지에 다른 기사의 전문이 실린다."""
    other = (
        "전남광주의 한 의대 3학년에 재학 중인 A씨는 최근 전공 선택을 놓고 고민이 깊어졌다. " * 20
    )
    page = parse_article_page(
        f"""
        <html><body><div class="view"><div id="articleBody"><div itemprop="articleBody">
        <p>{LEAD}</p><p>{SECOND}</p><p>{THIRD}</p></div></div></div>
        <div class="more"><p>{other}</p><p>{other}</p></div></body></html>
        """
    )

    assert page.text.split("\n") == [LEAD, SECOND, THIRD]
