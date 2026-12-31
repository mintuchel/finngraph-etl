"""clustering 의 Mock 데이터셋 — gold/<case>/<scenario>.json 파일 하나가 시나리오(테스트) 하나.

DB 에 기대지 않는다. 시나리오 파일은 사건 1~N 개와 그 기사 전문을 담고, 정답은 구조 자체다 —
어떤 `events[]` 밑에 있는지가 그 기사의 사건 라벨이다. 종목은 이름으로 적고 그대로 entities 서브벡터 키가 된다.

파일 스키마:
    case        케이스 이름. 폴더 이름과 같아야 한다
    title       시나리오 한 줄 설명 (무엇 vs 무엇)
    note        함정의 이유, 운영 출력과의 차이 (선택)
    events[]    사건
      id          사건 id. 데이터셋 전체에서 유일
      title       사람이 읽는 사건 설명 (날짜·금액 포함)
      articles[]  그 사건의 기사
        id            기사 id (문자열). 데이터셋 전체에서 유일. 원래 DB id 를 쓰지만 의미는 없다
        published_at  ISO 8601 — 시간 피처와 발행순 투입에 쓴다
        title, body   제목·본문 전문. body 는 문단 배열 (문자열도 받는다)
        stocks        상류(엔티티 연결)가 붙인 종목 이름 목록 — entities 서브벡터 입력. 채점 대상 아님
        link, note    선택

IDF 는 gold/idf.json — 운영 IDF 스냅샷을 고정한 모델 파라미터. entities 필드는 종목 이름으로 키잉.
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

from pipelines.news.clustering.document import FIELDS
from pipelines.news.clustering.vectorize import IdfTable, IdfTables


def load_scenarios(gold_dir: Path) -> list[dict[str, Any]]:
    """gold/<case>/*.json 을 읽어 케이스 폴더·파일 이름 순으로.

    각 시나리오에 `id`(case/stem) 를 붙이고, 기사마다 `event_id`·`case`·`scenario` 를 넣어 평평하게 쓸 수 있게 한다.
    published_at 은 datetime, body 는 문자열로 합친다.
    """
    paths = sorted(gold_dir.glob("*/*.json"))
    if not paths:
        raise RuntimeError(f"{gold_dir} 에 시나리오 파일이 없다")
    scenarios = []
    seen_events: dict[str, str] = {}
    seen_articles: dict[str, str] = {}
    for path in paths:
        rec = json.loads(path.read_text(encoding="utf-8"))
        folder = path.parent.name
        if rec.get("case", folder) != folder:
            raise RuntimeError(f"{path}: case={rec.get('case')!r} 가 폴더 이름과 다르다")
        rec["case"] = folder
        rec["id"] = f"{folder}/{path.stem}"
        if not rec.get("events"):
            raise RuntimeError(f"{path}: events 가 비었다")
        for ev in rec["events"]:
            if ev["id"] in seen_events:
                raise RuntimeError(f"{path}: 사건 {ev['id']} 가 {seen_events[ev['id']]} 에도 있다")
            seen_events[ev["id"]] = rec["id"]
            if not ev.get("articles"):
                raise RuntimeError(f"{path}: 사건 {ev['id']} 에 기사가 없다")
            for a in ev["articles"]:
                a["id"] = str(a["id"])
                if a["id"] in seen_articles:
                    raise RuntimeError(
                        f"{path}: 기사 {a['id']} 가 {seen_articles[a['id']]} 에도 있다"
                    )
                seen_articles[a["id"]] = rec["id"]
                for key in ("published_at", "title", "body", "stocks"):
                    if key not in a:
                        raise RuntimeError(f"{path}: 기사 {a['id']} 에 {key} 가 없다")
                a["published_at"] = datetime.fromisoformat(a["published_at"])
                if isinstance(a["body"], list):
                    a["body"] = "\n".join(a["body"])
                a["event_id"] = ev["id"]
                a["case"] = folder
                a["scenario"] = rec["id"]
        scenarios.append(rec)
    return scenarios


def flatten(scenarios: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """모든 시나리오의 기사를 발행순으로 한 리스트에."""
    articles = [a for s in scenarios for ev in s["events"] for a in ev["articles"]]
    return sorted(articles, key=lambda a: (a["published_at"], a["id"]))


def load_idf_tables(gold_dir: Path) -> IdfTables:
    snapshot = json.loads((gold_dir / "idf.json").read_text(encoding="utf-8"))
    count = int(snapshot["article_count"])
    return {
        field: IdfTable(
            document_frequency=snapshot["document_frequency"].get(field, {}), article_count=count
        )
        for field in FIELDS
    }
