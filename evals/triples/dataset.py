"""triples 골든셋 — gold/<category>/<name>.json 파일 하나가 문서(테스트) 하나.

DB 에 기대지 않는다. 종목 사전·stock_id 가 없고, 파일에 적힌 이름이 곧 종목이다. 로더가 파일 안에서만
유효한 stock_id 를 mentions 순서대로 붙이고, mentions 의 표기만으로 작은 StockMatcher 를 만든다 —
운영 워크플로(`extract_document(title, body)`)가 사전 전체 없이 같은 매치를 되찾는다.

파일 스키마:
    link          문서 URL (선택)
    published_at  발행일 YYYY-MM-DD (선택)
    title         제목
    body          본문 전문. 문단 배열 — 줄마다 한 문단. 로더가 "\\n" 으로 이어 붙인다 (문자열도 받는다)
    mentions      제목·본문에서 종목 사전(StockMatcher)에 걸린 종목 전부. [{name, surfaces, role}]
                  name      사전 표준명 (stocks.name)
                  surfaces  제목·본문에 적힌 그대로의 표기들 (사전에 걸린 것만)
                  role      엔티티 필터의 정답
                            company      표기가 이 상장사를 가리킨다 — 삼중항의 양 끝이 될 수 있다
                            not_company  표기가 이 상장사를 가리키지 않는다 (동명 일반어·조각·보일러플레이트)
    triples       나와야 할 삼중항 — news_triples 행과 같은 모양.
                  [{subject, relation, object, item, tense, alt_relations?, optional?, note?}]
                  subject·object  mentions 의 name 이고 role 이 company 여야 한다
                  item            SUPPLIES_TO 만. 제목·본문에 적힌 그대로의 품목 구
                  tense           past_or_present_fact · future_or_planned · modal_possibility
                  alt_relations   이 술어로 나와도 정답 (선택)
                  optional        나오면 정답, 없어도 놓친 것이 아님 (선택)
                  비어 있으면 "관계 없음" 이 정답
    note          문서 단위 메모 (선택)
    label_status  unlabeled → draft_<날짜> → reviewed_<날짜> (선택). unlabeled 는 role 이 비어 있어도 된다

분류(category)는 폴더 이름이다. 파일에는 적지 않는다.
"""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path
from typing import Any, get_args

from pipelines.stocks.matcher import StockMatcher, build_entries
from pipelines.triples.models import Tense
from pipelines.triples.ontology.predicate_dict import PREDICATE_DICT, REGISTERED_PREDICATES
from pipelines.triples.workflow import join_article

RELATIONS = REGISTERED_PREDICATES
TENSES = set(get_args(Tense))
ROLES = {"company", "not_company"}
MENTION_KEYS = {"name", "surfaces", "role"}
TRIPLE_KEYS = {
    "subject",
    "relation",
    "object",
    "item",
    "tense",
    "alt_relations",
    "optional",
    "note",
}
UNLABELED = "unlabeled"

_WHITESPACE = re.compile(r"\s+")


def has_item(relation: str) -> bool:
    """품목 인자가 있는 술어인가 (SUPPLIES_TO)."""
    return "item" in PREDICATE_DICT[relation]["arguments"]


def load_cases(gold_dir: Path, limit: int | None = None) -> list[dict[str, Any]]:
    """gold/<category>/*.json 을 폴더·파일 이름 순으로. 각 원소는 파일 내용 + `category`·`id`.
    body 는 문자열로 합쳐 둔다."""
    paths = sorted(gold_dir.glob("*/*.json"), key=lambda p: (p.parent.name, len(p.stem), p.stem))
    if not paths:
        raise RuntimeError(f"{gold_dir} 에 골든셋 파일이 없다")
    cases = []
    for path in paths:
        rec = json.loads(path.read_text(encoding="utf-8"))
        rec["category"] = path.parent.name
        rec["id"] = f"{path.parent.name}/{path.stem}"
        validate(path, rec)
        if isinstance(rec["body"], list):
            rec["body"] = "\n".join(rec["body"])
        rec.setdefault("link", "")
        rec.setdefault("published_at", "")
        rec.setdefault("note", "")
        rec.setdefault("label_status", "")
        for t in rec["triples"]:
            t.setdefault("item", None)
            t.setdefault("alt_relations", [])
            t.setdefault("optional", False)
            t.setdefault("note", "")
        cases.append(rec)
    return cases[:limit]


def validate(path: Path, rec: dict[str, Any]) -> None:
    """스키마와 라벨 일관성. 어긋나면 파일 이름과 함께 RuntimeError."""
    for key in ("title", "body", "mentions", "triples"):
        if key not in rec:
            raise RuntimeError(f"{path}: {key} 가 없다")
    if not isinstance(rec["body"], (list, str)):
        raise RuntimeError(f"{path}: body 는 문단 배열 또는 문자열이어야 한다")
    body = "\n".join(rec["body"]) if isinstance(rec["body"], list) else rec["body"]
    article = join_article(rec["title"], body)
    labeled = rec.get("label_status") != UNLABELED

    roles: dict[str, str | None] = {}
    surfaces: dict[str, str] = {}
    for mention in rec["mentions"]:
        extra = set(mention) - MENTION_KEYS
        if extra:
            raise RuntimeError(f"{path}: mentions 항목에 모르는 키 {sorted(extra)}")
        name = mention.get("name")
        if not name:
            raise RuntimeError(f"{path}: mentions 항목에 name 이 없다")
        if name in roles:
            raise RuntimeError(f"{path}: 종목 {name} 이 mentions 에 두 번 있다")
        role = mention.get("role")
        if role not in ROLES and (labeled or role is not None):
            raise RuntimeError(
                f"{path}: {name} 의 role {role!r} 는 {sorted(ROLES)} 중 하나여야 한다"
            )
        roles[name] = role
        if not mention.get("surfaces"):
            raise RuntimeError(f"{path}: {name} 의 surfaces 가 비어 있다")
        for surface in mention["surfaces"]:
            if surface in surfaces:
                raise RuntimeError(
                    f"{path}: 표기 {surface!r} 가 {surfaces[surface]} 와 {name} 양쪽에 있다"
                )
            if surface not in article:
                raise RuntimeError(f"{path}: 표기 {surface!r} 가 제목·본문에 없다")
            surfaces[surface] = name

    normalized_article = _WHITESPACE.sub(" ", article)
    for t in rec["triples"]:
        extra = set(t) - TRIPLE_KEYS
        if extra:
            raise RuntimeError(f"{path}: 삼중항에 모르는 키 {sorted(extra)}")
        for end in ("subject", "object"):
            if t.get(end) not in roles:
                raise RuntimeError(f"{path}: 삼중항 {end}={t.get(end)!r} 가 mentions 에 없다")
            if roles[t[end]] != "company":
                raise RuntimeError(
                    f"{path}: 삼중항 {end}={t[end]!r} 의 role 이 company 가 아니다 ({roles[t[end]]})"
                )
        if t["subject"] == t["object"]:
            raise RuntimeError(f"{path}: 삼중항 주체와 객체가 같다 ({t['subject']})")
        for rel in (t.get("relation"), *t.get("alt_relations", [])):
            if rel not in RELATIONS:
                raise RuntimeError(
                    f"{path}: relation {rel!r} 는 {sorted(RELATIONS)} 중 하나여야 한다"
                )
        if t.get("tense") not in TENSES:
            raise RuntimeError(
                f"{path}: tense {t.get('tense')!r} 는 {sorted(TENSES)} 중 하나여야 한다"
            )
        item = t.get("item")
        if has_item(t["relation"]):
            if not item:
                raise RuntimeError(f"{path}: {t['relation']} 삼중항에 item 이 없다")
            if _WHITESPACE.sub(" ", item) not in normalized_article:
                raise RuntimeError(f"{path}: item {item!r} 이 제목·본문에 그대로 없다")
        elif item:
            raise RuntimeError(f"{path}: {t['relation']} 는 item 을 받지 않는다 ({item!r})")


def build_item(case: dict[str, Any]) -> dict[str, Any]:
    """평가 러너가 쓰는 모양.

    stock_id 는 이 파일 안에서만 의미 있는 번호 — mentions 순서대로 1 부터. `_stock_matcher` 가
    mentions 의 표기만 담은 StockMatcher, `_roles` 가 id → 정답 역할, `_gold_triples` 가 id 로 바꾼
    정답, `_names` 가 id → 이름.
    """
    ids: dict[str, int] = {}
    rows: list[tuple[str, int, str, str]] = []
    for mention in case["mentions"]:
        sid = ids.setdefault(mention["name"], len(ids) + 1)
        for surface in mention["surfaces"]:
            rows.append((surface, sid, "", mention["name"]))
    gold_triples = [
        {
            **t,
            "subject_stock_id": ids[t["subject"]],
            "object_stock_id": ids[t["object"]],
        }
        for t in case["triples"]
    ]
    return {
        "_case_id": case["id"],
        "title": case["title"],
        "body": case["body"],
        "link": case["link"],
        "_stock_matcher": StockMatcher(build_entries(rows)),
        "_names": {sid: name for name, sid in ids.items()},
        "_roles": {ids[m["name"]]: m["role"] for m in case["mentions"]},
        "_gold_triples": gold_triples,
        "_case": case,
    }


def main() -> None:
    """파일 검증만 — `python -m evals.triples.dataset [category ...]`. 문제 파일을 전부 나열한다."""
    gold_dir = Path(__file__).resolve().parent / "gold"
    wanted = set(sys.argv[1:])
    failures = 0
    counts: dict[str, int] = {}
    for path in sorted(gold_dir.glob("*/*.json")):
        if wanted and path.parent.name not in wanted:
            continue
        try:
            rec = json.loads(path.read_text(encoding="utf-8"))
            validate(path, rec)
            if rec.get("label_status") == UNLABELED:
                raise RuntimeError(f"{path}: 아직 unlabeled 다")
        except (RuntimeError, json.JSONDecodeError) as exc:
            failures += 1
            print(f"FAIL {exc}")
            continue
        counts[path.parent.name] = counts.get(path.parent.name, 0) + 1
    print("OK " + ", ".join(f"{k} {v}" for k, v in counts.items()) + f" / 실패 {failures}")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
