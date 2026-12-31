"""get_logger 가 요청마다 INFO 한 줄씩 내는 외부 로거를 끄는지. DEBUG 면 다시 보인다."""

from __future__ import annotations

import logging
from types import SimpleNamespace

import pytest

from pipelines.common import logging as app_logging


@pytest.fixture(autouse=True)
def _restore_levels():
    saved = {name: logging.getLogger(name).level for name in app_logging.QUIET_LOGGERS}
    yield
    for name, level in saved.items():
        logging.getLogger(name).setLevel(level)


@pytest.mark.parametrize(
    "log_level, expected", [("INFO", logging.WARNING), ("DEBUG", logging.NOTSET)]
)
@pytest.mark.parametrize("name", ["httpx", "httpx2", "typesafe_sdk", "google_genai.models"])
def test_request_loggers_are_quiet_unless_debug(monkeypatch, name, log_level, expected):
    monkeypatch.setattr(app_logging, "get_settings", lambda: SimpleNamespace(log_level=log_level))

    app_logging.get_logger("pipelines.test")

    assert logging.getLogger(name).level == expected
