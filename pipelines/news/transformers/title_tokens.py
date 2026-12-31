"""제목 → 형태소 토큰. 제목 유사 중복 제거(filters/duplicate_filter)가 비교하는 단위다.

종목 사전에 걸린 표기는 Kiwi 에 맡기지 않고 제목에 적힌 그대로 한 토큰으로 넣는다. Kiwi 는
"삼성전자"를 삼성 / 전자, "LG엔솔"을 LG / 엔 / 솔 처럼 문맥마다 다르게 쪼개서, 같은 종목이 제목마다
다른 토큰이 된다. 표준명으로 바꾸지는 않는다("LG엔솔" 을 "LG에너지솔루션" 으로 고치지 않는다) —
토큰이 별칭 사전의 종목 연결에 묶이지 않아, 별칭이 다른 종목으로 옮겨가도 저장된 토큰이 그대로
맞는다. 대신 표기가 다른 같은 종목은 다른 토큰이다.
"""

from __future__ import annotations

from pipelines.news.clustering.preprocess import _kiwi
from pipelines.stocks.matcher import StockMatcher

TITLE_TOKEN_TAGS = frozenset({"NNG", "NNP", "SL", "SN"})


def title_tokens(title: str, stock_matcher: StockMatcher) -> list[str]:
    """제목의 토큰을 등장 순서대로(중복 포함) 돌려준다. 전부 소문자다.

    종목 표기 구간은 같은 길이의 공백으로 가린 뒤 Kiwi 에 넘긴다 — 가리지 않으면 종목 토큰과
    Kiwi 가 쪼갠 조각이 함께 들어간다. 길이를 지켜야 Kiwi 토큰의 위치가 원문과 맞는다.
    """
    masked = list(title)
    positioned: list[tuple[int, str]] = []
    for match in stock_matcher.extract(title):
        masked[match.start : match.end] = " " * (match.end - match.start)
        positioned.append((match.start, match.text.lower()))
    for token in _kiwi().tokenize("".join(masked)):
        if token.tag in TITLE_TOKEN_TAGS:
            positioned.append((token.start, token.form.lower()))
    positioned.sort(key=lambda entry: entry[0])
    return [token for _, token in positioned]
