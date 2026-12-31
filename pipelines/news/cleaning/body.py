"""추출한 기사 본문에 남은 안내 문구를 줄 단위로 지운다.

본문 영역은 extractors/article_html 이 고른다. 여기서는 본문 문장일 수 없는 줄만 규칙 하나로 지우고,
애매하면 남긴다 — 안내 문구가 한 줄 남는 것보다 기사 문장이 사라지는 쪽이 나쁘다. 요약 단계가 저장된
본문에 다시 적용하므로 여러 번 적용해도 결과가 같아야 한다.
"""

from __future__ import annotations

import re

from pipelines.news.cleaning.text import clean_text

_EMAIL = r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+"
_ROLE = r"(?:(?:선임|전문|수습|객원|인턴|사진)\s?)?(?:기자|특파원|PD|앵커|논설위원)"
_REPORTER = rf"(?:(?:글|사진|취재|영상)\s*[·:=]?\s*)?[가-힣]{{2,4}}\s*{_ROLE}"
_DATETIME = (
    r"(?:\d{4}|\d{2})[-./]\s?\d{1,2}[-./]\s?\d{1,2}\.?"
    r"(?:\s*(?:오전|오후)?\s*\d{1,2}:\d{2}(?::\d{2})?)?"
)

_LEADING_BYLINE = re.compile(
    rf"^(?:[\[(](?:[^\[\])=\n]{{1,20}}=[^\])\n]{{1,30}}|[^\[\])\n]{{0,25}}{_ROLE})[\])]\s*"
    rf"(?:{_REPORTER}\s*[=｜|]\s*)?"
    rf"|[^\s=]{{2,15}}\s?=\s?{_REPORTER}\s*[=｜|]\s*)"
)

_NOISE_LINES = {
    "reporter": re.compile(
        rf"[\[(/▶]*\s*(?:[^\s=/]{{1,15}}\s*[=/]\s*)?{_REPORTER}(?:\s*[·,/]?\s*{_REPORTER})*\s*[\])]*"
    ),
    "email": re.compile(rf"[^.!?]{{0,40}}{_EMAIL}[^.!?]{{0,20}}"),
    "timestamp": re.compile(
        rf"(?:(?:기사)?(?:최종\s?)?(?:입력|수정|등록|승인|송고|업데이트)(?:시간|일)?\s*:?\s*{_DATETIME}[\s|]*)+"
    ),
    "hashtag": re.compile(r"(?:#[^#]{1,30})+"),
    "phone": re.compile(r"(?:전화|TEL)?[\s:]*0\d{1,2}[-)\s]\s?\d{3,4}-\d{4}", re.IGNORECASE),
    "ui": re.compile(
        r"[\[▶☞\s]*(?:(?:기자명\s.{2,10}기자\s|이\s?기자의\s?)?다른\s?기사\s?(?:더\s?)?보기|관련\s?기사|키워드|스크랩(?:\s?버튼)?|"
        r"SNS\s?기사\s?보내기|이\s?기사를\s?공유합니다|댓글(?:\s?\(?\d+\)?)?|공유(?:하기)?|프린트|"
        r"글자\s?크기|닫기|AI\s?핵심\s?요약|beta|좋아요|슬퍼요|화나요|후속기사\s?원해요|후원하기|"
        r"원본\s?기사\s?보기\s?:.{1,30}|원문\s?링크)[\]\s]*",
        re.IGNORECASE,
    ),
}

_NOTICE_MAX_CHARS = 160
_NOTICES = {
    "copyright": re.compile(
        r"저작권자\s*[(©ⓒ]|무단\s*(?:전재|복제|배포)|all rights reserved|^\W*(?:copyright\b|[©ⓒ])",
        re.IGNORECASE,
    ),
    "tip": re.compile(
        r"제보를?\s*(?:기다|받습니다|받고\s있|부탁)|제보받습니다|"
        r"제보\s?하기$|제보가\s*(?:뉴스로\s*만들어|뉴스가\s*됩니다|[^.]{1,15}의?\s*시작)|^\W*(?:카카오톡|이메일|메일)\s*[:@\w]*.*제보"
    ),
    "subscribe": re.compile(
        r"기사를?\s*구독하시려면|구독\s*신청\s*버튼|(?:구독|채널을?\s*추가)해\s?주세요"
    ),
    "comment": re.compile(r"\d+자\s*이내로\s*써\s*주세요|건전한\s*토론문화"),
    "video_player": re.compile(
        r"to view this video|enable javascript|^web browser that$|supports html5 video",
        re.IGNORECASE,
    ),
}
_NARRATIVE_END = re.compile(r"(?<!니)다[.\"'”’]*$")


def noise_reason(line: str) -> str | None:
    """본문이 아닌 줄이면 걸린 규칙 이름, 본문이면 None."""
    for reason, pattern in _NOISE_LINES.items():
        if pattern.fullmatch(line):
            return reason
    if len(line) <= _NOTICE_MAX_CHARS and not _NARRATIVE_END.search(line):
        for reason, pattern in _NOTICES.items():
            if pattern.search(line):
                return reason
    return None


def clean_article_body(text: str, article_title: str = "") -> str:
    """안내 문구 줄, 줄 앞의 매체·기자 표기, 본문 첫머리에 반복된 제목을 지운다."""
    title = clean_text(article_title)
    lines: list[str] = []
    for raw_line in (text or "").splitlines():
        line = " ".join(raw_line.split())
        if not line or noise_reason(line):
            continue
        line = _LEADING_BYLINE.sub("", line)
        if not line or noise_reason(line):
            continue
        if not lines and title and clean_text(line) == title:
            continue
        lines.append(line)
    return "\n".join(lines)
