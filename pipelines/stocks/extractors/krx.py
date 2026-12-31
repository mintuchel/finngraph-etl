"""pykrx 호출. KRX는 로그인이 필요하다(pykrx가 환경변수 KRX_ID/KRX_PW를 읽는다)."""

from __future__ import annotations

import os
from datetime import date

from pipelines.common.config import get_settings
from pipelines.common.failures import ConfigError


def _ensure_credentials() -> None:
    settings = get_settings()
    if not (settings.krx_id and settings.krx_pw):
        raise ConfigError("KRX_ID/KRX_PW가 비어 있다")
    os.environ.setdefault("KRX_ID", settings.krx_id)
    os.environ.setdefault("KRX_PW", settings.krx_pw)


def fetch_fundamentals(day: date) -> list[dict]:
    """하루치 전종목 BPS/PER/PBR/EPS/DIV/DPS.

    alternative=False를 명시한다. True면 휴장일에 인접 영업일 데이터를 대신 돌려줘,
    휴장일 날짜로 엉뚱한 값이 적재된다.
    """
    _ensure_credentials()
    from pykrx import stock

    frame = stock.get_market_fundamental_by_ticker(
        day.strftime("%Y%m%d"), market="ALL", alternative=False
    )
    if frame is None or frame.empty:
        return []
    frame = frame.reset_index()
    frame = frame.rename(columns={frame.columns[0]: "ticker"})
    return frame[["ticker", "BPS", "PER", "PBR", "EPS", "DIV", "DPS"]].to_dict("records")
