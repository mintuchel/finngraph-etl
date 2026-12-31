"""주달(judal.co.kr) 테마. 서버 렌더링 HTML이라 텍스트를 그대로 돌려주고 파싱은 transformer가
한다.

테마당 종목 페이지를 한 번씩 받으므로 job은 `HttpClient(per_second=1)`로 연다.
"""

from __future__ import annotations

from pipelines.common.clients.http import HttpClient, endpoint_must_exist

BASE_URL = "https://www.judal.co.kr/"


def fetch_theme_list(client: HttpClient) -> str:
    with endpoint_must_exist("pipelines/themes/extractors/judal.py"):
        return client.get_text(BASE_URL, {"view": "themeList"})


def fetch_theme_stocks(client: HttpClient, theme_idx: int) -> str:
    return client.get_text(BASE_URL, {"view": "stockList", "themeIdx": theme_idx})
