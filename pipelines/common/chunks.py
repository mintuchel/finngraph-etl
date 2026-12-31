"""수집 대상을 mapped task 단위로 나누는 공통 청크 분할."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TypeVar

T = TypeVar("T")

CHUNK_SIZE = 50

def chunked(items: Sequence[T], size: int = CHUNK_SIZE) -> list[list[T]]:
    """items 를 순서대로 size 개씩 나눈다. 비어 있으면 빈 목록이다."""
    if size < 1:
        raise ValueError(f"청크 크기는 1 이상이어야 한다: {size}")
    return [list(items[i : i + size]) for i in range(0, len(items), size)]
