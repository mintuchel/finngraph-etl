from __future__ import annotations

from collections import Counter, defaultdict
from collections.abc import Sequence
from datetime import datetime, timedelta
from typing import Any

from pipelines.common.logging import get_logger
from pipelines.news.utils.article_fields import article_url_hashes, parse_pub_date

logger = get_logger(__name__)

TITLE_TOKENS_KEY = "_title_tokens"


def remove_duplicate_by_url(
    items: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    unique_items = []
    removed_items = []
    seen_hash_map = {}

    for item in items:
        hashes = article_url_hashes(item)
        matched_hash = next((h for h in hashes if h in seen_hash_map), None)

        if matched_hash:
            removed_items.append(
                {
                    "removed_item": item,
                    "matched_item": seen_hash_map[matched_hash],
                    "reason": f"URL 해시 중복: {matched_hash}",
                    "similarity": 1.0,
                }
            )

            continue

        unique_items.append(item)

        for h in hashes:
            seen_hash_map[h] = item

    logger.debug(f"총 {len(items)}개 중 {len(removed_items)}개 URL 중복으로 인한 드랍")

    return unique_items, removed_items


class _TitleIndex:
    """토큰 역색인. 토큰을 하나라도 공유하는 제목만 자카드를 잰다."""

    def __init__(self) -> None:
        self._entries: list[tuple[frozenset[str], datetime, Any]] = []
        self._postings: dict[str, list[int]] = defaultdict(list)

    def add(self, tokens: frozenset[str], published_at: datetime, ref: Any) -> None:
        if not tokens:
            return
        position = len(self._entries)
        self._entries.append((tokens, published_at, ref))
        for token in tokens:
            self._postings[token].append(position)

    def most_similar(
        self, tokens: frozenset[str], published_at: datetime, window: timedelta
    ) -> tuple[float, Any]:
        """발행 시각이 window 안인 제목 중 자카드가 가장 높은 것의 (유사도, ref).

        없으면 (0.0, None) 이다."""
        shared: Counter[int] = Counter()
        for token in tokens:
            shared.update(self._postings.get(token, ()))
        best: tuple[float, Any] = (0.0, None)
        for position, count in shared.items():
            other, other_published_at, ref = self._entries[position]
            if abs(published_at - other_published_at) > window:
                continue
            similarity = count / (len(tokens) + len(other) - count)
            if similarity > best[0]:
                best = (similarity, ref)
        return best


def remove_similar_titles(
    items: list[dict[str, Any]],
    stored_titles: list[tuple[str, datetime, Sequence[str]]],
    threshold: float,
    window_days: int,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """제목이 거의 같은 받아쓰기 기사를 뺀다.

    제목을 형태소 토큰의 집합(1-gram — 순서와 횟수는 버린다)으로 보고 자카드를 잰다. 기사의 토큰은
    `_title_tokens`(TITLE_TOKENS_KEY)에서, 저장 기사의 토큰은 stored_titles 의 (제목, 발행 시각,
    토큰)에서 읽는다 — 토큰화는 호출자가 한다(title_tokens.title_tokens).

    발행 시각순으로 보면서, 발행 시각이 window_days 일 이내인 저장 기사 또는 배치에서 이미 남긴
    기사와 자카드가 threshold 이상이면 버린다. 배치 안에서는 먼저 발행된 기사가 남는다. 토큰이
    없는 기사는 비교하지 않고 남긴다.
    남은 기사의 순서는 입력 순서다."""
    window = timedelta(days=window_days)
    stored = _TitleIndex()
    for title, published_at, tokens in stored_titles:
        stored.add(frozenset(tokens), published_at, title)
    batch = _TitleIndex()

    published = [parse_pub_date(item["pubDate"]) for item in items]
    removed_at: dict[int, dict[str, Any]] = {}
    for position in sorted(range(len(items)), key=lambda p: published[p]):
        item = items[position]
        tokens = frozenset(item.get(TITLE_TOKENS_KEY) or ())
        if not tokens:
            continue
        similarity, stored_title = stored.most_similar(tokens, published[position], window)
        if similarity >= threshold:
            removed_at[position] = {
                "removed_item": item,
                "matched_title": stored_title,
                "reason": "저장된 기사와 제목이 유사하다",
                "similarity": similarity,
            }
            continue
        similarity, kept_item = batch.most_similar(tokens, published[position], window)
        if similarity >= threshold:
            removed_at[position] = {
                "removed_item": item,
                "matched_item": kept_item,
                "matched_title": kept_item.get("title", ""),
                "reason": "배치 안에서 먼저 발행된 기사와 제목이 유사하다",
                "similarity": similarity,
            }
            continue
        batch.add(tokens, published[position], item)

    kept = [item for position, item in enumerate(items) if position not in removed_at]
    removed = [removed_at[position] for position in sorted(removed_at)]
    logger.debug(f"총 {len(items)}개 중 {len(removed)}개 제목 유사 중복으로 인한 드랍")
    return kept, removed
