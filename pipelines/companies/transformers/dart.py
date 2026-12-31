from __future__ import annotations

from io import BytesIO
from xml.etree import ElementTree
from zipfile import BadZipFile, ZipFile

from pipelines.companies.models import BalanceSheet, DartCorp

_BS_ACCOUNTS = {
    "자산총계": "total_assets",
    "부채총계": "total_liabilities",
    "자본총계": "total_equity",
}


def parse_corp_codes(zip_bytes: bytes) -> list[DartCorp]:
    try:
        archive = ZipFile(BytesIO(zip_bytes))
    except BadZipFile as exc:
        raise ValueError(f"corpCode 응답이 zip이 아니다: {zip_bytes[:200]!r}") from exc

    xml_names = [name for name in archive.namelist() if name.lower().endswith(".xml")]
    if len(xml_names) != 1:
        raise ValueError(f"corpCode zip에서 XML 하나를 기대했으나 {archive.namelist()}")

    corps: list[DartCorp] = []
    for element in ElementTree.fromstring(archive.read(xml_names[0])).iter("list"):
        corp_code = (element.findtext("corp_code") or "").strip()
        name = (element.findtext("corp_name") or "").strip()
        if not corp_code or not name:
            continue
        stock_code = (element.findtext("stock_code") or "").strip() or None
        corps.append(DartCorp(corp_code=corp_code, name=name, stock_code=stock_code))
    return corps


def parse_balance_sheets(rows: list[dict], year: int) -> list[BalanceSheet]:
    """회사별로 연결(CFS)이 있으면 연결, 없으면 별도(OFS)의 자산·부채·자본총계."""
    by_corp: dict[str, dict[str, dict[str, int | None]]] = {}
    for row in rows:
        field = _BS_ACCOUNTS.get(row.get("account_nm", "").strip())
        if row.get("sj_div") != "BS" or field is None:
            continue
        by_div = by_corp.setdefault(row["corp_code"], {})
        by_div.setdefault(row["fs_div"], {})[field] = _amount(row.get("thstrm_amount"))

    sheets = []
    for corp_code, by_div in by_corp.items():
        values = by_div.get("CFS") or by_div.get("OFS") or {}
        sheets.append(
            BalanceSheet(
                corp_code=corp_code,
                fiscal_year=year,
                total_assets=values.get("total_assets"),
                total_equity=values.get("total_equity"),
                total_liabilities=values.get("total_liabilities"),
            )
        )
    return sheets


def _amount(value: str | None) -> int | None:
    cleaned = (value or "").replace(",", "").strip()
    if cleaned in ("", "-"):
        return None
    return int(cleaned)
