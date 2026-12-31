"""평가 결과 기록 — runs/<timestamp>_<git sha>.json 과 콘솔 요약.

어느 커밋의 파이프라인이 얼마였는지 남기는 것이 목적이다. runs/ 는 git 에 넣지 않는다.
"""

from __future__ import annotations

import json
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


def git_sha() -> str:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"], capture_output=True, text=True, check=True
        )
        return out.stdout.strip()
    except Exception:
        return "nogit"


def git_dirty() -> bool:
    try:
        out = subprocess.run(["git", "status", "--porcelain"], capture_output=True, text=True)
        return bool(out.stdout.strip())
    except Exception:
        return False


def save_run(stage_dir: Path, summary: dict[str, Any], details: list[dict[str, Any]]) -> Path:
    runs_dir = stage_dir / "runs"
    runs_dir.mkdir(parents=True, exist_ok=True)
    now = datetime.now(UTC)
    sha = git_sha()
    path = runs_dir / f"{now.strftime('%Y%m%dT%H%M%SZ')}_{sha}.json"
    payload = {
        "stage": stage_dir.name,
        "ran_at": now.isoformat(),
        "git_sha": sha,
        "git_dirty": git_dirty(),
        "summary": summary,
        "details": details,
    }
    path.write_text(
        json.dumps(payload, ensure_ascii=False, indent=2, default=str), encoding="utf-8"
    )
    return path


def fmt_prf(name: str, m: dict[str, float]) -> str:
    return (
        f"{name:<28} P {m['precision']:.3f}  R {m['recall']:.3f}  F1 {m['f1']:.3f}"
        f"   (tp {m['tp']} fp {m['fp']} fn {m['fn']})"
    )
