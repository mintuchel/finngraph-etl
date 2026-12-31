"""테마 목록을 청크 파일로 나눈다.

extract는 목록 조회(1회)와 테마별 상세 조회(테마당 1~2회)로 나뉜다. 목록 task가 테마를 청크로
나눠 `{source}_list_{n}.json`에 쓰고, 청크마다 mapped task가 상세를 받아 `{source}_{n}.json`에 쓴다.
XCom에는 경로만 싣는다.
"""

from __future__ import annotations

from pathlib import Path

from pipelines.themes.models import Theme
from pipelines.themes.snapshots import snapshot_dir, write_snapshot

THEME_CHUNK_SIZE = 50


def write_chunks(themes: list[Theme], source: str, size: int | None = None) -> list[str]:
    """테마 목록을 size개씩(기본 THEME_CHUNK_SIZE) 청크 파일로 쓰고 경로 목록을 돌려준다."""
    size = size or THEME_CHUNK_SIZE
    folder = snapshot_dir()
    paths = []
    for n, start in enumerate(range(0, len(themes), size)):
        path = write_snapshot(themes[start : start + size], folder / f"{source}_list_{n:03d}.json")
        paths.append(str(path))
    return paths


def output_path(chunk_path: str | Path) -> Path:
    """`naver_list_003.json` → 같은 폴더의 `naver_003.json`."""
    chunk = Path(chunk_path)
    return chunk.with_name(chunk.name.replace("_list_", "_", 1))
