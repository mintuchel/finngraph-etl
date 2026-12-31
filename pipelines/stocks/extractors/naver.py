from __future__ import annotations

from datetime import date

from pipelines.common.clients.http import HttpClient

SISE_URL = "https://api.finance.naver.com/siseJson.naver"
TREND_URL = "https://stock.naver.com/api/stockSecurity/investor-trend/v2/domestic/{ticker}/paged"
DETAIL_URL = "https://stock.naver.com/api/domestic/detail/{ticker}/detail"
QUOTES_URL = "https://polling.finance.naver.com/api/realtime/domestic/stock/{tickers}"
QUOTES_BATCH_SIZE = 100

TREND_BACKFILL_DAYS = 300
TREND_MAX_PAGE_SIZE = 200
TREND_EXCHANGE_TYPE = "krx"


def fetch_sise(client: HttpClient, symbol: str, start: date, end: date) -> str:
    """수정주가 일봉. symbol에 'KOSPI'를 주면 지수 일봉(거래일 달력)이 온다."""
    return client.get_text(
        SISE_URL,
        {
            "symbol": symbol,
            "requestType": "1",
            "startTime": start.strftime("%Y%m%d"),
            "endTime": end.strftime("%Y%m%d"),
            "timeframe": "day",
        },
    )


def fetch_trend(client: HttpClient, ticker: str, days: int = TREND_BACKFILL_DAYS) -> list[dict]:
    """최신 거래일부터 days개의 items를 합쳐서 돌려준다.

    index는 size 단위 페이지 번호다(size=100&index=2 → 201~300번째). 200개씩 꽉 채운 뒤 남은
    개수를 마지막 페이지 size로 하되, 그 size가 지금까지 받은 개수를 나누지 못하면(예: 350 →
    200+150) 페이지 번호를 맞출 수 없으므로 200으로 받고 남는 만큼 잘라낸다.
    """
    url = TREND_URL.format(ticker=ticker)
    items: list[dict] = []
    while len(items) < days:
        offset = len(items)
        size = min(TREND_MAX_PAGE_SIZE, days - offset)
        if offset % size:
            size = TREND_MAX_PAGE_SIZE
        page = client.get_json(
            url,
            {"exchangeType": TREND_EXCHANGE_TYPE, "size": str(size), "index": str(offset // size)},
        )
        items.extend(page["items"])
        if not page.get("hasNext") or not page["items"]:
            break
    return items[:days]


def fetch_detail(client: HttpClient, ticker: str) -> dict:
    """종목 상세. 당일 시세·투자지표·외국인 한도와 기업개요(comment1~3)가 함께 온다."""
    return client.get_json(DETAIL_URL.format(ticker=ticker), {"codeType": "KRX"})


def fetch_quotes(client: HttpClient, tickers: list[str]) -> list[dict]:
    """여러 종목(QUOTES_BATCH_SIZE 이하)의 당일 시세. 응답 순서는 요청 순서와 같다.

    최상위 *Raw 필드는 KRX 정규장 기준이다(integratedPriceInfo 는 NXT 를 합친 값이라 시가가
    다르다). 종목 상세(detail)의 시가·고가·저가·현재가·거래량·거래대금과 같은 값이다.
    """
    if len(tickers) > QUOTES_BATCH_SIZE:
        raise ValueError(f"한 호출에 {QUOTES_BATCH_SIZE}종목까지다: {len(tickers)}")
    return client.get_json(QUOTES_URL.format(tickers=",".join(tickers)))["datas"]
