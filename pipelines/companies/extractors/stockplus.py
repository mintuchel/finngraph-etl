from __future__ import annotations

from pipelines.common.clients.http import HttpClient

STATEMENTS_URL = (
    "https://mweb-api.stockplus.com/api/companies/KOREA-A{ticker}/financial_statements.json"
)


def fetch_statements(client: HttpClient, ticker: str) -> dict:
    return client.get_json(STATEMENTS_URL.format(ticker=ticker))
