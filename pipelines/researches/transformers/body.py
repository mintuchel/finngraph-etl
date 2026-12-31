"""리포트 본문(HTML) → researches.body — 저장 시 한 번 만들어 두는 본문 텍스트.

태그만 지운 순수 본문이다. 서버 표시·검색이 이 텍스트를 보고, 원문 HTML 은 content 에 그대로 둔다.
"동사" 같은 원문 표현은 종목명으로 바꾸지 않는다 — 표시용 본문에 "에코프로비엠는" 같은 치환 흔적을
남기지 않기 위해서다.

- `<p>` 경계는 빈 줄(문단), `<br>` 은 줄바꿈으로 살리고 나머지 태그는 지운다.
- 연속 공백·nbsp 는 공백 하나로, 빈 문단은 버린다.
"""

from __future__ import annotations

import re

from bs4 import BeautifulSoup

_BLANK = re.compile(r"[ \t ]+")
PARAGRAPH_BREAK = "\n\n"


def build_body(content_html: str) -> str:
    soup = BeautifulSoup(content_html, "lxml")
    for br in soup.find_all("br"):
        br.replace_with("\n")
    paragraphs = [p.get_text() for p in soup.find_all("p")] or [soup.get_text()]
    cleaned = []
    for paragraph in paragraphs:
        lines = (_BLANK.sub(" ", line).strip() for line in paragraph.split("\n"))
        text = "\n".join(line for line in lines if line)
        if text:
            cleaned.append(text)
    return PARAGRAPH_BREAK.join(cleaned)
