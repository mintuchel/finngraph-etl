#!/usr/bin/env python
"""Airflow DAG 파싱 검증 스크립트.

`dags/` 아래 모든 DAG 파일을 Airflow DagBag으로 실제 로드해서 import 에러가 없는지 확인한다.
DAG 구조가 올바른지(순환 참조, 잘못된 인자, 깨진 import 등)는 airflow가 설치된 상태에서 DagBag으로
파싱해야 검증된다.

로컬 실행:
    uv sync --extra airflow
    uv run python scripts/validate_dags.py

성공 시 발견한 dag_id 목록을 출력하고 0으로 종료, import 에러가 하나라도 있으면 1로 종료한다.
"""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = REPO_ROOT / "dags"


def main() -> int:
    if not DAGS_DIR.is_dir():
        print(f"dags 디렉터리를 찾을 수 없음: {DAGS_DIR}", file=sys.stderr)
        return 1

    tmp_home = tempfile.mkdtemp(prefix="airflow-dagcheck-")
    os.environ.setdefault("AIRFLOW_HOME", tmp_home)
    os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")
    os.environ.setdefault("AIRFLOW__CORE__UNIT_TEST_MODE", "True")

    try:
        from airflow.models.dagbag import DagBag
    except ImportError as exc:
        print(
            "apache-airflow가 설치되어 있지 않습니다. "
            "`uv sync --extra airflow` 후 실행하세요.\n"
            f"원인: {exc}",
            file=sys.stderr,
        )
        return 1

    sys.path.insert(0, str(REPO_ROOT))
    dag_bag = DagBag(dag_folder=str(DAGS_DIR))

    if dag_bag.import_errors:
        print(f"DAG import 에러 {len(dag_bag.import_errors)}건 발견:", file=sys.stderr)
        for filename, traceback in dag_bag.import_errors.items():
            print(f"\n--- {filename} ---", file=sys.stderr)
            print(traceback, file=sys.stderr)
        return 1

    dag_ids = sorted(dag_bag.dag_ids)
    if not dag_ids:
        print("경고: 로드된 DAG가 없습니다. dags/ 내용을 확인하세요.", file=sys.stderr)

    print(f"DAG import 에러 없음. 로드된 DAG {len(dag_ids)}개: {dag_ids}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
