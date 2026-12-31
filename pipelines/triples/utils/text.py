from __future__ import annotations

import re


def normalize_whitespace(s: str) -> str:
    return re.sub(r"\s+", "", s)


STANDALONE_TAILS = frozenset(
    "은 는 이 가 을 를 의 와 과 도 에 로 만 측 등 "
    "에서 에게 으로 부터 까지 과의 와의 에는 에도 로는 로도 로서 로써 에서는 에서도 에게는 까지는 "
    "으로부터 로부터 에서부터 에게서 한테 한테서 으로서 으로써 으로는 으로도 과는 와는 과도 와도 "
    "처럼 보다 마다 조차 마저 까지도 이나 나 이라도 라도 이든 든 이라면 라면 "
    "측은 측이 측도 등은 등이 등과 등의 등을 등에 등도 "
    "다 이다 였다 이었다 다는 이라는 라는 이라고 라고 이며 며 이고 고 이지만 지만 인 이란 "
    "란".split()
)

_NAME_CHARS = re.compile(r"[가-힣A-Za-z0-9&]+")


def is_standalone_mention(sentence: str, surface: str) -> bool:
    """문장 안에서 표기가 더 긴 이름의 일부가 아니라 그 자체로 한 번이라도 쓰였는가.

    매처는 사전에 없는 긴 이름("SK텔링크", "LS전선") 안에서 짧은 표기("SK", "LS")를 잡아낸다.
    그 문장이 관계의 근거라면 당사자는 긴 이름의 회사이지 짧은 표기의 회사가 아니다. 표기 뒤에
    이어지는 한글·영숫자가 없거나 조사(STANDALONE_TAILS)뿐일 때만 홀로 쓰인 것으로 본다. 표기가
    문장에 없으면(다른 표기로 적힌 경우) True 다.
    """
    if surface not in sentence:
        return True
    start = 0
    while True:
        index = sentence.find(surface, start)
        if index < 0:
            return False
        before = sentence[index - 1] if index > 0 else ""
        tail_match = _NAME_CHARS.match(sentence, index + len(surface))
        tail = tail_match.group(0) if tail_match else ""
        if not _NAME_CHARS.fullmatch(before or " ") and (tail == "" or tail in STANDALONE_TAILS):
            return True
        start = index + 1
