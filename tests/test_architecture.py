"""pyproject.toml 의 import-linter 계약(폴더 간 의존 규칙)을 확인한다."""

from __future__ import annotations

from importlinter.cli import lint_imports


def test_import_contracts_hold():
    assert lint_imports(no_cache=True) == 0
