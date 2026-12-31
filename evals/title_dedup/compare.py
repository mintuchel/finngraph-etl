"""제목 유사 중복 제거의 토큰 방식 비교 — 같은 제목 집합에 방식만 바꿔 제거 건수를 센다.

    .venv/bin/python -m evals.title_dedup.compare evals/title_dedup/titles.json evals/title_dedup/pairs.json

방식 (모두 자카드, 발행 시각 ±1일, 먼저 발행된 기사가 남는다):
    morph1        형태소 1-gram, 종목은 제목 표기 그대로 — 운영(transformers/title_tokens.title_tokens)
    morph1_name   형태소 1-gram, 종목은 표준명 한 토큰("LG엔솔"·"LG에너지솔루션" → STOCK:LG에너지솔루션)
    morph2        형태소 2-gram — 운영 토큰을 제목 순서대로 놓고 이웃한 둘씩 묶는다
    char3         문자 3-gram — 말머리·문장부호·공백을 뺀 글자를 3자씩

pairs.json 에는 임계값 0.5 에서 방식별로 제거된 쌍(a 가 버려진 제목, b 가 남은 제목)을 쓴다.
DB(종목 사전)가 필요하다.
"""

from __future__ import annotations

import json
import re
import sys
from datetime import datetime, timedelta

from pipelines.news.clustering.preprocess import _kiwi
from pipelines.news.transformers.title_tokens import TITLE_TOKEN_TAGS, title_tokens
from pipelines.stocks.matcher import get_stock_matcher

METHODS = {
    "morph1": "형태소 1-gram (운영)",
    "morph1_name": "형태소 1-gram, 종목 표준명",
    "morph2": "형태소 2-gram",
    "char3": "문자 3-gram",
}
THRESHOLDS = (0.4, 0.5, 0.6)
WINDOW = timedelta(days=1)

TITLE_TAG_PATTERN = re.compile(r"\[[^\]]*\]|\([^)]*\)")
TITLE_NOISE_PATTERN = re.compile(r"[^0-9a-z가-힣]")


def char_trigrams(title: str) -> frozenset[str]:
    text = TITLE_NOISE_PATTERN.sub("", TITLE_TAG_PATTERN.sub("", title.lower()))
    return frozenset(text[i : i + 3] for i in range(len(text) - 2))


def name_tokens(title: str, stock_matcher) -> frozenset[str]:
    """title_tokens 와 같되 종목 토큰이 제목 표기가 아니라 표준명이다."""
    masked = list(title)
    tokens = set()
    for match in stock_matcher.extract(title):
        masked[match.start : match.end] = " " * (match.end - match.start)
        tokens.add(f"STOCK:{match.entry.name}")
    tokens.update(
        token.form.lower()
        for token in _kiwi().tokenize("".join(masked))
        if token.tag in TITLE_TOKEN_TAGS
    )
    return frozenset(tokens)


def jaccard(a: frozenset[str], b: frozenset[str]) -> float:
    return len(a & b) / len(a | b) if a and b else 0.0


def removed_pairs(
    rows: list[dict], method: str, threshold: float
) -> list[tuple[dict, dict, float]]:
    kept: list[dict] = []
    removed = []
    for row in rows:
        best = max(
            (
                (jaccard(row[method], other[method]), other)
                for other in kept
                if abs(row["pub"] - other["pub"]) <= WINDOW
            ),
            default=(0.0, None),
            key=lambda pair: pair[0],
        )
        if best[0] >= threshold:
            removed.append((row, best[1], best[0]))
        else:
            kept.append(row)
    return removed


def main() -> int:
    titles_path, pairs_path = sys.argv[1], sys.argv[2]
    rows = json.load(open(titles_path))
    for row in rows:
        row["pub"] = datetime.fromisoformat(row["pub"])
    rows.sort(key=lambda row: row["pub"])

    stock_matcher = get_stock_matcher()
    for row in rows:
        sequence = title_tokens(row["title"], stock_matcher)
        row["tokens"] = sequence
        row["morph1"] = frozenset(sequence)
        row["morph1_name"] = name_tokens(row["title"], stock_matcher)
        row["morph2"] = frozenset(f"{a} {b}" for a, b in zip(sequence, sequence[1:], strict=False))
        row["char3"] = char_trigrams(row["title"])

    print(f"대상 {len(rows)}건")
    pairs = {}
    for method, label in METHODS.items():
        pieces = sum(len(row[method]) for row in rows) / len(rows)
        counts = []
        for threshold in THRESHOLDS:
            removed = removed_pairs(rows, method, threshold)
            counts.append(f"t={threshold} {len(removed):3} ({len(removed) / len(rows):.1%})")
            if threshold == 0.5:
                pairs[method] = [
                    {"a": row["title"], "b": other["title"], "s": round(score, 2)}
                    for row, other, score in removed
                ]
        print(f"{label} | 제목당 조각 {pieces:.1f} | " + " | ".join(counts))
    json.dump(pairs, open(pairs_path, "w"), ensure_ascii=False, indent=1)

    removed_titles = {method: {pair["a"] for pair in found} for method, found in pairs.items()}
    base = removed_titles["morph1"]
    for method in ("morph1_name", "morph2", "char3"):
        other = removed_titles[method]
        print(
            f"t=0.5 운영 ∩ {METHODS[method]}: {len(base & other)}"
            f" | 운영만 {len(base - other)} | {METHODS[method]}만 {len(other - base)}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
