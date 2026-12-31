"""기사 제목 정리: 선두 브라켓 제거, 말줄임으로 잘린 제목 복원."""

from __future__ import annotations

import re

from pipelines.news.cleaning.text import get_printable_text

TITLE_LEADING_BRACKET_PATTERN = re.compile(r"^(?:\s*\[[^\]]*\])+\s*")


def remove_leading_title_brackets(title: str) -> str:
    """제목 선두의 "[속보]" 같은 브라켓 태그들을 제거한다. 저장 전 제목 정리용."""

    if not title:
        return ""

    return TITLE_LEADING_BRACKET_PATTERN.sub("", title).strip()


TITLE_TRUNCATION_SUFFIXES = ("...", "…")
TITLE_PRESS_SUFFIX_PATTERN = re.compile(r"\s+[-|]\s+[^-|]{1,20}$")


def _collapse_spaces(text: str) -> str:
    return " ".join(text.split())


def restore_truncated_title(title: str, page_title: str) -> str:
    """검색 API 가 말줄임(…)으로 자른 제목을 기사 페이지의 제목으로 복원한다.

    페이지 제목은 선두 브라켓과 언론사 꼬리를 지운 뒤, 잘린 제목의 앞부분으로 시작하고 더 길 때만
    쓴다. 잘리지 않았거나 페이지 제목이 맞지 않으면 원래 제목을 그대로 돌려준다.
    """

    stripped = title.rstrip()
    suffix = next((s for s in TITLE_TRUNCATION_SUFFIXES if stripped.endswith(s)), None)
    if suffix is None:
        return title

    prefix = _collapse_spaces(stripped[: -len(suffix)])
    if not prefix:
        return title

    page = remove_leading_title_brackets(_collapse_spaces(get_printable_text(page_title)))
    for candidate in (TITLE_PRESS_SUFFIX_PATTERN.sub("", page), page):
        if candidate.startswith(prefix) and len(candidate) > len(prefix):
            return candidate

    return title
