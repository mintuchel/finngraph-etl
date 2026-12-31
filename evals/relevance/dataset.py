"""relevance 의 Mock 데이터셋 — gold/<case>/<name>.json 파일 하나가 기사(테스트 케이스) 하나.

폴더(case)가 곧 기대 결과다. `deal`·`benefit`·`risk` 는 그 게이트로 통과해야 하는 제목이고,
`drop` 은 걸러져야 하는 제목이다. 로더가 첫 번째 기업의 type 이 폴더와 맞는지 확인한다.

DB 에 기대지 않는다. 관련성 필터는 제목만 보므로 본문이 없고, 종목 사전도 없다 — 파일에 적힌
기업 목록이 곧 매처가 제목에서 잡았을 종목이다. 첫 번째 기업이 검색 종목이고 나머지는 제목의 다른
상장사다. 운영과 같이 전부 판정·채점한다 — 통과한 기업은 저마다의 유형으로 기사에 연결된다.

파일 스키마 (키 순서도 이대로):
    title       기사 제목 — 필터가 보는 유일한 입력
    companies   제목 기업. [{surface, name, is_company, type, valid}]  ← 전부 채점, 첫 행이 검색 종목
                surface     제목에 실제로 쓰인 표기 (jev 가 보는 문자열)
                name        사전 표준명
                is_company  표기가 그 상장사(또는 그룹·비상장 계열사)를 가리키는가
                type        통과시키는 게이트 — has_deal·has_benefit·has_risk, 걸러질 기업은 ""
                valid       세 게이트 중 하나를 통과하는가. type 이 "" 이면 false, 아니면 true.
                            is_company 가 false 면 false 여야 한다

기업이 통과(연결)하는 것은 is_company ∧ valid 일 때다. 기사는 기업이 하나라도 통과하면 passed,
아니면 invalid — `gold_bucket` 이 계산한다. 폴더는 첫 번째 기업(검색 종목)의 type 이다 — drop 폴더의
기사라도 제목의 다른 기업이 통과하면 그 기업에 연결돼 저장된다. 파일에는 stock_id 가 없다 — 운영
item 이 요구하는 번호는 `build_item` 이 파일 안 순서(1부터)로 붙인다.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

COMPANY_KEYS = ("surface", "name", "is_company", "type", "valid")
GATE_TYPES = ("has_deal", "has_benefit", "has_risk")
DROP_TYPE = ""
FOLDER_TYPES = {"deal": "has_deal", "benefit": "has_benefit", "risk": "has_risk", "drop": DROP_TYPE}


def load_cases(gold_dir: Path, limit: int | None = None) -> list[dict[str, Any]]:
    """gold/<case>/*.json 을 케이스 폴더·파일 이름 순으로. 각 원소는 파일 내용 + `case`·`id`(case/stem)."""
    paths = sorted(gold_dir.glob("*/*.json"), key=lambda p: (p.parent.name, p.stem))
    if not paths:
        raise RuntimeError(f"{gold_dir} 에 케이스 파일이 없다")
    cases = []
    for path in paths:
        rec = json.loads(path.read_text(encoding="utf-8"))
        folder = path.parent.name
        if rec.get("case", folder) != folder:
            raise RuntimeError(f"{path}: case={rec.get('case')!r} 가 폴더 이름과 다르다")
        rec["case"] = folder
        rec["id"] = f"{folder}/{path.stem}"
        _validate(path, rec)
        _validate_folder(path, rec)
        cases.append(rec)
    return cases[:limit]


def _validate(path: Path, rec: dict[str, Any]) -> None:
    for key in ("title", "companies"):
        if key not in rec:
            raise RuntimeError(f"{path}: {key} 가 없다")
    if not rec["companies"]:
        raise RuntimeError(f"{path}: companies 가 비어 있다 — 판정 기업이 하나는 있어야 한다")
    for comp in rec["companies"]:
        for key in COMPANY_KEYS:
            if key not in comp:
                raise RuntimeError(f"{path}: 기업 {comp.get('surface')!r} 에 {key} 가 없다")
        for key in ("is_company", "valid"):
            if not isinstance(comp[key], bool):
                raise RuntimeError(f"{path}: {comp['surface']} {key} 는 true/false 여야 한다")
        if not comp["is_company"] and comp["valid"]:
            raise RuntimeError(
                f"{path}: {comp['surface']} 는 is_company=false 인데 valid=true — "
                "그 기업이 아니면 valid 는 false 여야 한다"
            )
        if comp["type"] not in (*GATE_TYPES, DROP_TYPE):
            raise RuntimeError(
                f"{path}: {comp['surface']} type {comp['type']!r} 는 "
                f'{", ".join(GATE_TYPES)} 또는 "" 여야 한다'
            )
        if comp["valid"] != (comp["type"] != DROP_TYPE):
            raise RuntimeError(
                f"{path}: {comp['surface']} 는 valid={comp['valid']} 인데 type={comp['type']!r} — "
                '통과하면 게이트 type, 걸러지면 "" 여야 한다'
            )


def _validate_folder(path: Path, rec: dict[str, Any]) -> None:
    """폴더와 첫 번째 기업(검색 종목)의 type 이 맞는가. drop 이면 걸러지는 라벨이어야 한다."""
    folder = rec["case"]
    if folder not in FOLDER_TYPES:
        raise RuntimeError(f"{path}: 폴더 {folder!r} 는 {', '.join(FOLDER_TYPES)} 중 하나여야 한다")
    first = rec["companies"][0]
    expected = FOLDER_TYPES[folder]
    if first["type"] != expected:
        raise RuntimeError(
            f"{path}: {folder} 폴더의 첫 번째 기업은 type={expected!r} 여야 한다 "
            f"(지금 {first['type']!r})"
        )
    if folder != "drop" and not gold_passes(first):
        raise RuntimeError(
            f"{path}: {folder} 폴더의 첫 번째 기업은 통과(is_company ∧ valid)여야 한다"
        )


def gold_passes(comp: dict[str, Any]) -> bool:
    return bool(comp["is_company"] and comp["valid"])


def gold_bucket(case: dict[str, Any]) -> str:
    """기사의 기대 결과. 제목 기업이 하나라도 통과하면 passed, 아니면 invalid."""
    return "passed" if any(gold_passes(comp) for comp in case["companies"]) else "invalid"


def build_item(case: dict[str, Any]) -> dict[str, Any]:
    """운영 `filter_relevant_news` 가 받는 item 모양. 제목 기업은 `_title_stocks`, 검색 종목은 첫 번째.

    stock_id 는 파일 안 순서(1부터)다 — 운영 판정이 종목을 번호로 짝짓기만 하므로 실제 번호는 필요 없다.
    """
    title_stocks = [
        {"stock_id": i, "name": comp["name"], "surface": comp["surface"]}
        for i, comp in enumerate(case["companies"], start=1)
    ]
    first = title_stocks[0]
    return {
        "_case_id": case["id"],
        "title": case["title"],
        "description": "",
        "link": "",
        "_query_stock": {"stock_id": first["stock_id"], "name": first["name"]},
        "_title_stocks": title_stocks,
        "_case": case,
    }
