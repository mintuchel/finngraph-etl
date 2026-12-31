"""jev 호출 지연 요약 — 청크 요약 로그 한 줄에 붙는 문자열."""

from __future__ import annotations

import pytest

from pipelines.common.clients.jev import latency_summary


def test_summary_reports_count_p50_p95_and_max():
    latencies = [float(i) for i in range(1, 101)]

    assert latency_summary(latencies) == "jev 100건 p50 50ms p95 95ms 최대 100ms"


def test_summary_uses_seconds_above_one_second():
    assert latency_summary([180.0, 200.0, 1400.0]) == "jev 3건 p50 200ms p95 1.4s 최대 1.4s"


def test_summary_of_nothing():
    assert latency_summary([]) == "jev 0건"


def test_check_answers_names_the_missing_question_keys():
    from pipelines.common.clients.jev import check_answers

    with pytest.raises(RuntimeError, match="c1_role"):
        check_answers({"c0_is_company": 1, "c1_role": 2}, {"c0_is_company": object()})


def test_check_answers_passes_when_every_question_is_answered():
    from pipelines.common.clients.jev import check_answers

    check_answers({"a": 1}, {"a": 2, "extra": 3})


@pytest.mark.parametrize("key", ["", "bad key", "한글키"])
def test_unusable_key_is_a_config_error(monkeypatch, key):
    from types import SimpleNamespace

    from pipelines.common.clients import jev
    from pipelines.common.failures import ConfigError

    settings = SimpleNamespace(jev_api_key=key, jev_model="jev-latest", jev_request_timeout=10.0)
    monkeypatch.setattr(jev, "get_settings", lambda: settings)

    with pytest.raises(ConfigError, match="JEV_API_KEY"):
        jev.async_client()
