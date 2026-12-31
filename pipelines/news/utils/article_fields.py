"""기사 dict 의 URL·발행 시각을 읽는 공용 함수. 수집·필터·저장이 같은 규칙을 쓴다."""

from __future__ import annotations

import hashlib
from datetime import datetime
from email.utils import parsedate_to_datetime
from typing import Any
from uuid import UUID


def url_hash(url: str) -> UUID:
    """URL 의 중복 판정 키 — UTF-8 바이트의 MD5(128비트)를 UUID 로 담은 값.

    DB 의 생성 컬럼 link_hash·original_link_hash(`md5(link)::uuid`)와 같은 값이다. 한쪽을 바꾸면
    장부에 있는 기사를 알아보지 못하므로 함께 바꾼다. 보안 용도가 아니다."""
    return UUID(bytes=hashlib.md5(url.encode("utf-8"), usedforsecurity=False).digest())


def article_url_hashes(item: dict[str, Any]) -> list[UUID]:
    """기사의 중복 판정 키 — 네이버 link 와 언론사 originallink 의 해시. 앞뒤 공백만 지운다.

    정규화(쿼리 제거·소문자화)는 하지 않는다. 기사 id 를 쿼리에 담는 CMS
    (`articleView.html?idxno=`)가 많아서 쿼리를 버리면 서로 다른 기사가 한 키로 묶인다.
    네이버 검색은 같은 기사에 같은 링크 쌍을 돌려주므로 글자 그대로 해싱해도 같은 기사를
    놓치지 않는다 — 표기만 다른 사본은 제목이 같아 remove_similar_titles 가 거른다.
    DB 의 link_hash·original_link_hash 와도 이 값으로 비교한다."""
    return list(
        dict.fromkeys(
            url_hash(u.strip())
            for u in (item.get("link"), item.get("originallink"))
            if u and u.strip()
        )
    )


def parse_pub_date(value: str) -> datetime:
    """네이버 pubDate(RFC 2822, 예 "Tue, 27 Oct 2026 09:46:00 +0900")를 시간대 포함 datetime 으로.

    비었거나 형식이 다르거나 시간대가 없으면 ValueError 다. 시간대 없는 값을 받으면 cutoff
    (시간대 포함)와 비교하는 순간 TypeError 가 나므로 여기서 거른다."""
    try:
        parsed = parsedate_to_datetime(value)
    except TypeError as exc:
        raise ValueError(f"pubDate 를 읽을 수 없다: {value!r}") from exc
    if parsed.tzinfo is None:
        raise ValueError(f"시간대가 없는 pubDate: {value!r}")
    return parsed
