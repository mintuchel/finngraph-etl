from __future__ import annotations

from dataclasses import dataclass

import pandas as pd
import yfinance as yf

from pipelines.common.clients.yahoo import yahoo_errors, yahoo_symbol


@dataclass(frozen=True)
class YahooFinancials:
    """재무제표 두 표의 열은 결산일, 행은 계정이다. 금액은 currency(재무제표 통화) 단위다."""

    currency: str
    income: pd.DataFrame
    balance: pd.DataFrame
    revenue_estimate: pd.DataFrame


def fetch_financials(ticker: str) -> YahooFinancials:
    """연간 손익계산서·재무상태표(최대 4년)와 올해·내년 매출 추정치."""
    stock = yf.Ticker(yahoo_symbol(ticker))
    with yahoo_errors():
        return YahooFinancials(
            currency=stock.info["financialCurrency"],
            income=stock.income_stmt,
            balance=stock.balance_sheet,
            revenue_estimate=stock.revenue_estimate,
        )
