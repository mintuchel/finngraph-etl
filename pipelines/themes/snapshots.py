"""테마 task 간 인계 파일.

extract → merge → load는 Airflow task가 달라 메모리를 공유하지 못한다. 테마 목록을
저장소 루트의 `var/themes/YYYYMMDD/{judal,naver,merged}.json`에 쓰고 XCom엔 경로 문자열만 싣는다.
LocalExecutor라 모든 task가 같은 컨테이너·같은 `./var` 마운트를 본다. 폴더는 .gitignore되어
있고 날짜별로 쌓인다(정리는 수동). 같은 날 재실행은 덮어쓴다.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

from pydantic import TypeAdapter

from pipelines.themes.models import Theme

DATA_ROOT = Path(__file__).resolve().parents[2] / "var" / "themes"

_THEMES = TypeAdapter(list[Theme])


def snapshot_dir() -> Path:
    folder = DATA_ROOT / date.today().strftime("%Y%m%d")
    folder.mkdir(parents=True, exist_ok=True)
    return folder


def write_snapshot(themes: list[Theme], path: Path) -> Path:
    tmp = path.with_suffix(".json.tmp")
    tmp.write_bytes(_THEMES.dump_json(themes, indent=2))
    tmp.replace(path)
    return path


def read_snapshot(path: str | Path) -> list[Theme]:
    return _THEMES.validate_json(Path(path).read_bytes())
