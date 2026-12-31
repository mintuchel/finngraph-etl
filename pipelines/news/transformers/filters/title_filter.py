"""제목 필터 — 제목만 보고 jev 에 보낼 기사를 추린다 (LLM 없음).

두 가지를 본다. 검색 종목이 제목에 나오는가(종목명·별칭, stock_matches.match_title_stocks), 그리고
제목이 제외 패턴(말머리·스포츠·종목 나열)에 걸리는가.
"""

import re
from typing import Any

from pipelines.news.cleaning.text import clean_text, get_printable_text
from pipelines.news.cleaning.title import remove_leading_title_brackets
from pipelines.news.transformers.stock_matches import match_title_stocks
from pipelines.stocks.matcher import StockMatcher

EXCLUDE_REPORT_KEYWORDS = [
    "단독",
    "기획",
    "심층",
    "르포",
    "인터뷰",
    "취재",
    "분석",
    "해설",
    "사설",
    "칼럼",
    "기자수첩",
    "탐사",
    "팩트체크",
]

EXCLUDE_TITLE_TAG_PATTERN = re.compile(r"\[\s*(포토|표)\s*\]")

EXCLUDE_FEATURED_STOCK_TAG_PATTERN = re.compile(r"\[\s*[^\]\s][^\]]*특징주[^\]]*\]")

EXCLUDE_PRICE_NOTE_PATTERN = re.compile(r"주가\s*,\s*\d{1,2}월\s*\d{1,2}일")

EXCLUDE_SPORTS_PATTERN = re.compile(
    r"프로농구|프로배구|K리그|V리그|KBL|WKBL|한국시리즈|정규시즌|포스트시즌|플레이오프|사령탑|"
    r"\[\s*프로(?:야구|농구|배구)\s*\]|"
    r"(?<![가-힣])[가-힣]{3}\s?감독(?:[이은는의과와을]|(?![가-힣]))|"
    r"(?:\d+|최다)\s?연[승패]|역전승|꺾고|격파|우천\s*취소"
)

SPORTS_BUSINESS_PATTERN = re.compile(
    r"중계|실적|영업이익|영업익|매출|수요|후원|스폰서|광고|IP|콘텐츠|티켓|굿즈|주가|목표가"
)

EXCLUDE_TITLE_PATTERNS = (
    EXCLUDE_TITLE_TAG_PATTERN,
    EXCLUDE_FEATURED_STOCK_TAG_PATTERN,
    EXCLUDE_PRICE_NOTE_PATTERN,
)

LISTING_MIN_COMPANIES = 4

LIST_ONLY_MIN_ITEMS = 2

_LIST_ITEM = r"[^\s·ㆍ・]+"
NO_QUERY_STOCK = "검색 종목 없음"

LIST_ONLY_TITLE_PATTERN = re.compile(
    rf"{_LIST_ITEM}(?:\s*[·ㆍ・]\s*{_LIST_ITEM}){{{LIST_ONLY_MIN_ITEMS - 1},}}(?:\s*등)?[\s.…]*"
)


def find_excluded_title_match(title: str) -> str | None:
    """제목이 제외 패턴·키워드에 걸리면 걸린 문자열을, 아니면 None 을 돌려준다."""

    for pattern in EXCLUDE_TITLE_PATTERNS:
        if match := pattern.search(title):
            return match.group(0)

    if (match := EXCLUDE_SPORTS_PATTERN.search(title)) and not SPORTS_BUSINESS_PATTERN.search(
        title
    ):
        return f"스포츠 {match.group(0)}"

    cleaned_title = clean_text(title)
    for keyword in EXCLUDE_REPORT_KEYWORDS:
        if clean_text(keyword) in cleaned_title:
            return keyword

    return None


def find_listing_match(title: str, listing: int) -> str | None:
    """종목 나열 제목이면 판정 근거를, 아니면 None 을 돌려준다.

    listing 은 제목 기업 매치가 센, 구분자로 이어진 기업 수(`_title_listing`)다.
    """

    if listing >= LISTING_MIN_COMPANIES:
        return f"종목 나열 {listing}개"

    if LIST_ONLY_TITLE_PATTERN.fullmatch(remove_leading_title_brackets(title)):
        return "나열뿐인 제목"

    return None


def filter_titles(
    items: list[dict[str, Any]], stock_matcher: StockMatcher | None = None
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """제목에 검색 종목이 나오고 제외 패턴에 걸리지 않는 기사만 남긴다.

    먼저 제목을 개체 사전으로 훑어 검색 종목(이름·별칭)이 없는 기사를 버리고, 남은 기사에
    `_title_stocks`·`_title_listing` 을 붙인다(match_title_stocks). 그다음 제외 패턴을 본다
    (exclude_titles) — 종목 나열 판정이 `_title_listing` 을 쓰므로 이 순서다. 탈락 기사는
    `excluded_by` 에 근거를 남기고, 검색 종목이 없어 탈락했으면 NO_QUERY_STOCK 이다.
    """

    matched = match_title_stocks(items, stock_matcher)
    kept, excluded = exclude_titles(matched.kept)
    no_stock = [{"removed_item": item, "excluded_by": NO_QUERY_STOCK} for item in matched.removed]
    return kept, no_stock + excluded


def exclude_titles(
    items: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """제외 패턴이 하나라도 걸린 기사는 탈락시키고, 통과 기사는 제목 선두 브라켓을 제거한다.

    선두 브라켓([포토]·[…특징주])으로 거르므로 판정을 먼저 하고 제거는 통과 기사에만 한다.
    탈락 기사는 판정 근거를 남기도록 원본 제목을 유지한다. 종목 나열 제목도 여기서 거른다.
    """

    kept_items = []
    removed_items = []

    for item in items:
        title = get_printable_text(item.get("title", ""))
        excluded_by = find_excluded_title_match(title) or find_listing_match(
            title, item.get("_title_listing", 0)
        )

        if excluded_by is None:
            item["title"] = remove_leading_title_brackets(title)
            kept_items.append(item)
        else:
            removed_items.append({"removed_item": item, "excluded_by": excluded_by})

    return kept_items, removed_items
