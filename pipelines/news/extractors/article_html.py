"""기사 페이지 HTML 에서 제목·본문·기자명·발행사를 뽑는다.

본문은 Trafilatura 가 고른다. 다만 한국 언론사 페이지는 문단을 <p> 없이 <br> 과 맨 텍스트로 잇는
곳이 많고, Trafilatura 는 그런 페이지에서 사진 뒤 문단을 통째로 빠뜨린다. 그래서 사진 설명을 지우고
맨 텍스트를 <p> 로 감싼 뒤 넘긴다.

페이지가 본문 영역을 표시해 두었으면(schema.org articleBody) 그 안에서만 뽑는다. 다른 기사의 전문을
같은 페이지에 싣는 사이트(국민일보)에서 남의 본문이 섞이지 않게 한다.
"""

from __future__ import annotations

import re
from typing import NamedTuple

import trafilatura
from lxml import html as lxml_html
from lxml.html import HtmlElement

from pipelines.news.utils.body_quality import has_article_sentences


class ArticlePage(NamedTuple):
    """기사 페이지 하나에서 뽑은 것. 찾지 못한 항목은 빈 문자열이다."""

    text: str = ""
    title: str = ""
    author: str = ""
    publisher: str = ""


NAVER_BODY_ID = "dic_area"
_MARKED_BODY_XPATH = (
    "//*[@itemprop='articleBody'] | //*[@id='articleBody' or @id='article_body'"
    " or @id='article-body' or @id='articlebody']"
)
_CAPTION_XPATH = (
    ".//script | .//style | .//figure | .//figcaption"
    " | .//*[contains(@class, 'end_photo_org') or contains(@class, 'img_desc')"
    " or contains(@class, 'vod_player')]"
)
_CONTAINER_TAGS = ("div", "article", "section", "td", "main")
_BLOCK_TAGS = frozenset(
    "p div article section main header footer aside nav form table tbody tr td ul ol li dl "
    "h1 h2 h3 h4 h5 h6 figure blockquote pre hr iframe".split()
)
_BLOCK_XPATH = ".//br | " + " | ".join(f".//{tag}" for tag in sorted(_BLOCK_TAGS))
_NOT_NAMES = {"입력", "보기", "취재", "편집", "온라인"}
_CONTACT = re.compile(r"\([^)]*\)|[\w.+-]+@[\w.-]+")
_ROLE_SUFFIX = re.compile(
    r"\s*(?:(?:[가-힣]{2})?전문|선임|수습|객원|인턴|사진|촬영)?\s?(?:기자|특파원|PD|앵커)\b.*$"
)


def parse_article_page(page_html: str) -> ArticlePage:
    if not page_html.strip():
        return ArticlePage()
    root = lxml_html.fromstring(
        page_html.encode("utf-8"), parser=lxml_html.HTMLParser(encoding="utf-8")
    )
    metadata = trafilatura.extract_metadata(root)
    title = (metadata.title if metadata else "") or ""

    naver_body = root.xpath(f"//*[@id='{NAVER_BODY_ID}']")
    if naver_body:
        publisher = _first_text(root, "//*[contains(@class, 'media_end_head_top_logo')]//img/@alt")
        author = _first_text(root, "//*[contains(@class, 'byline_s')]")
        body = naver_body[0]
        _drop_captions(body)
        for summary in body.xpath(".//strong[contains(@class, 'media_end_summary')]"):
            summary.tag = "div"
        for element in body.iter("*"):
            element.attrib.pop("class", None)
        root = _standalone_document(body)
    else:
        publisher = (metadata.sitename if metadata else "") or ""
        author = (metadata.author if metadata else "") or ""
        marked = [
            element
            for element in root.xpath(_MARKED_BODY_XPATH)
            if has_article_sentences(element.text_content())
        ]
        if marked:
            root = _standalone_document(max(marked, key=lambda e: len(e.text_content())))

    return ArticlePage(
        text=_extract_text(root),
        title=title.strip(),
        author=_reporter_names(author, publisher),
        publisher=publisher.strip(),
    )


def _extract_text(root: HtmlElement) -> str:
    _drop_captions(root)
    for container in list(root.iter(*_CONTAINER_TAGS)):
        _wrap_bare_text(container)
    for article in root.xpath("//article"):
        if article.getparent() is not None and not has_article_sentences(article.text_content()):
            article.drop_tree()
    return trafilatura.extract(root, include_comments=False, include_tables=False) or ""


def _drop_captions(root: HtmlElement) -> None:
    for element in root.xpath(_CAPTION_XPATH):
        if element.getparent() is not None:
            element.drop_tree()


def _standalone_document(body: HtmlElement) -> HtmlElement:
    """본문 요소만 담은 문서. 관련기사나 섹션 분류 안내 같은 바깥 문구가 섞이지 않는다."""
    body.tail = None
    body.tag = "article"
    document = lxml_html.fromstring("<html><body></body></html>")
    document.find("body").append(body)
    return document


def _wrap_bare_text(container: HtmlElement) -> None:
    """<br> 로 끊긴 맨 텍스트와 인라인 요소를 <p> 로 묶는다. 블록 요소는 그대로 둔다."""
    children = list(container)
    has_bare_text = bool((container.text or "").strip()) or any(
        child.tag in ("br", "b", "strong") or (child.tail or "").strip() for child in children
    )
    if not has_bare_text:
        return

    blocks: list[HtmlElement] = []
    paragraph: HtmlElement | None = None

    def append_text(text: str | None) -> None:
        nonlocal paragraph
        if not text:
            return
        if paragraph is None:
            if not text.strip():
                return
            paragraph = lxml_html.Element("p")
            blocks.append(paragraph)
        if len(paragraph):
            paragraph[-1].tail = (paragraph[-1].tail or "") + text
        else:
            paragraph.text = (paragraph.text or "") + text

    append_text(container.text)
    for child in children:
        tail, child.tail = child.tail, None
        if child.tag == "br":
            paragraph = None
        elif not isinstance(child.tag, str):
            pass
        elif child.tag in _BLOCK_TAGS or child.xpath(_BLOCK_XPATH):
            blocks.append(child)
            paragraph = None
        else:
            if paragraph is None:
                paragraph = lxml_html.Element("p")
                blocks.append(paragraph)
            paragraph.append(child)
        append_text(tail)

    for child in list(container):
        container.remove(child)
    container.text = None
    container.extend(blocks)


def _first_text(root: HtmlElement, xpath: str) -> str:
    for found in root.xpath(xpath):
        text = found if isinstance(found, str) else found.text_content()
        if text.strip():
            return text.strip()
    return ""


def _reporter_names(author: str, publisher: str) -> str:
    """'이수민 기자; KPI뉴스' → '이수민'. 여러 명이면 쉼표로 잇는다."""
    names = []
    for part in re.split(r"[;,·]", _CONTACT.sub("", author)):
        name = _ROLE_SUFFIX.sub("", part).strip()
        last = name.split()[-1:] or [""]
        if re.fullmatch(r"[가-힣]{2,4}", last[0]):
            name = last[0]
        if name and name not in publisher and name not in _NOT_NAMES and name not in names:
            names.append(name)
    return ", ".join(names)
