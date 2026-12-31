"""본문 품질 판정 — 크롤러가 기사 대신 페이지 보일러플레이트를 가져온 경우를 저장 전에 걸러낸다.

운영 DB 6,077건 조사(2026-10-15): 본문이 같은 기사 43건은 전부 구독 안내(sentv)·동영상 안내(knn)
였고, 관련기사 제목 목록(news2day)·입력 시각 머리글(medigate)·깨진 인코딩(dizzo, UTF-8 을 latin-1 로
읽음)이 그 뒤를 이었다. 공통점은 한국어 문장이 0~1개라는 것이다. 정상 기사의 최소는 네이버 공시 요약
90자·문장 2개.
"""

from __future__ import annotations

import re

BODY_MIN_CHARS = 100
BODY_MAX_CHARS = 8000
BODY_MIN_SENTENCES = 2
BODY_LONG_CHARS = 300
MOJIBAKE_MAX_RATIO = 0.1

KOREAN_SENTENCE_END_PATTERN = re.compile(r"[가-힣][”’\"')\]]?\s*[.!?]")
MOJIBAKE_CHAR_PATTERN = re.compile(r"[\u0080-\u009fÀ-ÖØ-öø-ÿ]")
WHITESPACE_PATTERN = re.compile(r"\s+")


def count_korean_sentences(text: str) -> int:
    return len(KOREAN_SENTENCE_END_PATTERN.findall(text or ""))


def mojibake_ratio(text: str) -> float:
    compact = WHITESPACE_PATTERN.sub("", text or "")
    if not compact:
        return 0.0
    return len(MOJIBAKE_CHAR_PATTERN.findall(compact)) / len(compact)


def has_article_sentences(text: str) -> bool:
    """한국어 문장이 기사만큼 있는가. 제목 목록·안내 문구를 가려내며 길이 상·하한은 보지 않는다."""
    sentences = count_korean_sentences(text)
    return sentences >= BODY_MIN_SENTENCES or (sentences >= 1 and len(text) >= BODY_LONG_CHARS)


def assess_body(text: str) -> str:
    """저장할 본문이면 빈 문자열, 아니면 거른 이유(too_short·too_long·mojibake·few_sentences)."""
    text = (text or "").strip()
    if len(text) < BODY_MIN_CHARS:
        return "too_short"
    if len(text) > BODY_MAX_CHARS:
        return "too_long"
    if mojibake_ratio(text) > MOJIBAKE_MAX_RATIO:
        return "mojibake"
    if not has_article_sentences(text):
        return "few_sentences"
    return ""
