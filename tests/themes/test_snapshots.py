from __future__ import annotations

import pytest
from pydantic import ValidationError

from pipelines.themes.models import Theme, ThemeStock
from pipelines.themes.snapshots import read_snapshot, write_snapshot


def test_snapshot_round_trip_restores_dataclasses(tmp_path):
    themes = [
        Theme(
            name="2차전지",
            sources=("judal", "naver"),
            source_theme_id=39,
            description="배터리",
            stocks=(
                ThemeStock("006400", "삼성SDI", "배터리 셀 생산"),
                ThemeStock("373220", "LG에너지솔루션"),
            ),
        ),
        Theme(name="반도체", sources=("naver",)),
    ]

    path = write_snapshot(themes, tmp_path / "merged.json")

    assert read_snapshot(path) == themes
    assert "2차전지" in path.read_text(encoding="utf-8")


def test_snapshot_rejects_missing_fields(tmp_path):
    path = tmp_path / "bad.json"
    path.write_text('[{"name": "반도체"}]', encoding="utf-8")

    with pytest.raises(ValidationError):
        read_snapshot(path)
