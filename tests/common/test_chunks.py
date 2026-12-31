from __future__ import annotations

import pytest

from pipelines.common.chunks import chunked


def test_splits_in_order_with_short_tail():
    assert chunked(["a", "b", "c"], 2) == [["a", "b"], ["c"]]


def test_empty_items_make_no_chunks():
    assert chunked([]) == []


def test_rejects_size_below_one():
    with pytest.raises(ValueError):
        chunked(["a"], 0)
