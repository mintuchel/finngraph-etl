from __future__ import annotations

import pytest
from pydantic import ValidationError

from pipelines.common.config import Settings


def test_env_overrides(monkeypatch):
    monkeypatch.setenv("NEWS_SEARCH_MAX_PAGES", "7")
    monkeypatch.setenv("NEWS_CLUSTER_PROMOTE_SIZE", "5")
    monkeypatch.setenv("NEWS_CLUSTER_TEXT_WEIGHTS", "0.5, 1, 2,0.25")
    monkeypatch.setenv("NEWS_CLUSTER_TIME_WEIGHTS", "0,0,1")
    monkeypatch.setenv("NEWS_CLUSTER_MAX_SPAN_DAYS", "14")
    monkeypatch.setenv("NAVER_CLIENT_ID", "abc")

    s = Settings()

    assert s.cluster_max_span_days == 14

    assert s.search_max_pages == 7
    assert s.cluster_promote_size == 5
    assert s.cluster_text_weights == (0.5, 1.0, 2.0, 0.25)
    assert s.cluster_time_weights == (0.0, 0.0, 1.0)
    assert s.naver_client_id.get_secret_value() == "abc"


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("NEWS_CLUSTER_TEXT_WEIGHTS", "1,1,1"),
        ("NEWS_CLUSTER_TEXT_WEIGHTS", "1,1,1,1,1"),
        ("NEWS_CLUSTER_TIME_WEIGHTS", "0.1,0.1"),
        ("NEWS_CLUSTER_TIME_WEIGHTS", "a,b,c"),
    ],
)
def test_weight_length_is_validated(monkeypatch, name, value):
    """가중치 개수가 피처 수와 다르면 task 가 시작 시점에 실패해야 한다."""
    monkeypatch.setenv(name, value)
    with pytest.raises(ValidationError):
        Settings()


def test_jev_threshold_env_overrides(monkeypatch):
    monkeypatch.setenv("NEWS_RELEVANCE_COMPANY_MIN", "0.85")
    monkeypatch.setenv("NEWS_RELEVANCE_GATE_MIN", "0.65")
    monkeypatch.setenv("NEWS_ENTITY_COMPANY_MIN", "0.6")

    s = Settings()

    assert s.relevance_company_min == 0.85
    assert s.entity_company_min == 0.6
    assert s.relevance_gate_min == 0.65


@pytest.mark.parametrize("value", ["-0.1", "1.5", "abc"])
def test_jev_threshold_must_be_a_probability(monkeypatch, value):
    monkeypatch.setenv("NEWS_RELEVANCE_GATE_MIN", value)
    with pytest.raises(ValidationError):
        Settings()
