from __future__ import annotations

import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests

from pipelines.common.clients import http
from pipelines.common.clients.http import Blocked, HttpClient, HttpError, NotFound
from pipelines.common.failures import AuthError, EndpointGone, NonRetryableError

SECRET = "SECRET_CRTFC_KEY_123"


@pytest.fixture
def no_backoff(monkeypatch):
    """재시도 백오프(1·2·4초)를 0 으로 — 재시도 횟수·동작만 보는 테스트가 실제로 기다리지 않게."""
    monkeypatch.setattr(http, "_retry_wait", lambda attempt, response: 0.0)


@pytest.fixture
def server():
    """경로별로 (상태코드 목록)을 정해 두면 호출마다 하나씩 꺼내 응답하는 로컬 서버."""
    plan: dict[str, list] = {}
    calls: list[tuple[str, float, dict[str, str]]] = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            path = self.path.split("?")[0]
            calls.append((path, time.monotonic(), dict(self.headers)))
            statuses = plan.get(path, [200])
            status = statuses.pop(0) if len(statuses) > 1 else statuses[0]
            status, extra = status if isinstance(status, tuple) else (status, {})
            body = json.dumps({"ok": status == 200}).encode()
            self.send_response(status)
            for name, value in extra.items():
                self.send_header(name, value)
            self.send_header("Content-Type", "text/html")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{httpd.server_port}"
    yield base, plan, calls
    httpd.shutdown()


def test_get_json_ignores_content_type(server):
    base, _, _ = server
    with HttpClient(per_second=50) as client:
        assert client.get_json(f"{base}/ok") == {"ok": True}


def test_requests_are_spaced_evenly(server):
    base, _, calls = server
    with HttpClient(per_second=10) as client:
        for _ in range(4):
            client.get_json(f"{base}/ok")

    gaps = [b - a for (_, a, _h1), (_, b, _h2) in zip(calls, calls[1:], strict=False)]
    assert all(gap >= 0.08 for gap in gaps), gaps


def test_5xx_is_retried(server, no_backoff):
    base, plan, calls = server
    plan["/flaky"] = [503, 200]
    with HttpClient(per_second=50) as client:
        assert client.get_json(f"{base}/flaky") == {"ok": True}
    assert len(calls) == 2


def test_403_raises_blocked_without_query(server):
    base, plan, _ = server
    plan["/blocked"] = [403]
    with HttpClient(per_second=50) as client, pytest.raises(Blocked) as info:
        client.get_json(f"{base}/blocked", {"crtfc_key": SECRET})

    assert str(info.value).startswith("403 ")
    assert SECRET not in str(info.value)


def test_404_raises_http_error_not_blocked(server):
    base, plan, _ = server
    plan["/missing"] = [404]
    with HttpClient(per_second=50) as client, pytest.raises(HttpError) as info:
        client.get_json(f"{base}/missing", {"crtfc_key": SECRET})

    assert not isinstance(info.value, Blocked)
    assert isinstance(info.value, NotFound)
    assert not isinstance(info.value, NonRetryableError)
    assert str(info.value).startswith("404 ")
    assert SECRET not in str(info.value)


def test_401_raises_auth_error_without_retry_or_query(server):
    """키가 틀리면 다시 쳐도 같은 답이다. 재시도하지 않고, 항목 단위 except HttpError 에 묻히지 않는다."""
    base, plan, calls = server
    plan["/unauthorized"] = [401]
    with HttpClient(per_second=50) as client, pytest.raises(AuthError) as info:
        client.get_json(f"{base}/unauthorized", {"crtfc_key": SECRET})

    assert isinstance(info.value, NonRetryableError)
    assert not isinstance(info.value, HttpError)
    assert str(info.value).startswith("401 ")
    assert SECRET not in str(info.value)
    assert len(calls) == 1


def test_connection_error_does_not_leak_query(no_backoff):
    with HttpClient(per_second=50) as client, pytest.raises(HttpError) as info:
        client.get_json("http://127.0.0.1:9/x", {"crtfc_key": SECRET})

    assert SECRET not in str(info.value)
    assert info.value.__cause__ is None and info.value.__context__ is None


def test_retries_also_go_through_rate_limiter(server):
    base, plan, calls = server
    plan["/flaky"] = [503, 200]
    with HttpClient(per_second=1) as client:
        client.get_json(f"{base}/flaky")

    assert calls[1][1] - calls[0][1] >= 0.95


def test_urllib3_log_does_not_leak_query(caplog):
    import logging

    with caplog.at_level(logging.DEBUG, logger="urllib3.connectionpool"):
        logging.getLogger("urllib3.connectionpool").debug(
            '"%s %s" %s', "GET", f"/api/corpCode.xml?crtfc_key={SECRET}", 200
        )

    assert caplog.records
    assert all(SECRET not in r.getMessage() for r in caplog.records)


def test_per_call_headers_are_sent(server):
    base, _, calls = server
    with HttpClient(per_second=50) as client:
        client.get_json(f"{base}/ok", headers={"X-Naver-Client-Id": "abc"})
        client.get_json(f"{base}/ok")

    assert calls[0][2].get("X-Naver-Client-Id") == "abc"
    assert "X-Naver-Client-Id" not in calls[1][2]


def test_certificate_error_is_not_retried(monkeypatch):
    calls: list[str] = []

    def get(url, **kwargs):
        calls.append(url)
        raise requests.exceptions.SSLError(
            f"HTTPSConnectionPool(host='x'): Max retries exceeded with url: /a?crtfc_key={SECRET}"
            " (Caused by SSLError(SSLCertVerificationError(1, 'Hostname mismatch')))"
        )

    with HttpClient(per_second=50) as client, pytest.raises(HttpError) as info:
        monkeypatch.setattr(client._session, "get", get)
        client.get_json("https://x/a", {"crtfc_key": SECRET})

    assert len(calls) == 1
    assert "SSLError" in str(info.value) and SECRET not in str(info.value)
    assert info.value.__cause__ is None and info.value.__context__ is None


@pytest.mark.parametrize("status", [408, 529])
def test_408_and_529_are_retried(server, no_backoff, status):
    base, plan, calls = server
    plan["/flaky"] = [status, 200]
    with HttpClient(per_second=50) as client:
        assert client.get_json(f"{base}/flaky") == {"ok": True}
    assert len(calls) == 2


@pytest.mark.parametrize("status", [400, 501, 505])
def test_other_statuses_are_not_retried(server, status):
    base, plan, calls = server
    plan["/bad"] = [status]
    with HttpClient(per_second=50) as client, pytest.raises(HttpError):
        client.get_json(f"{base}/bad")
    assert len(calls) == 1


def test_410_raises_not_found_without_retry(server):
    base, plan, calls = server
    plan["/gone"] = [410]
    with HttpClient(per_second=50) as client, pytest.raises(NotFound) as info:
        client.get_json(f"{base}/gone")

    assert str(info.value).startswith("410 ")
    assert len(calls) == 1


def test_long_retry_after_raises_without_waiting(server, monkeypatch):
    base, plan, calls = server
    plan["/limited"] = [(429, {"Retry-After": "600"})]
    slept: list[float] = []
    monkeypatch.setattr(http.time, "sleep", slept.append)

    with HttpClient(per_second=50) as client, pytest.raises(Blocked):
        client.get_json(f"{base}/limited")

    assert len(calls) == 1
    assert slept == []


def test_short_retry_after_is_followed(server, monkeypatch):
    base, plan, calls = server
    plan["/limited"] = [(429, {"Retry-After": "3"}), 200]
    slept: list[float] = []
    monkeypatch.setattr(http.time, "sleep", slept.append)

    with HttpClient(per_second=50) as client:
        assert client.get_json(f"{base}/limited") == {"ok": True}

    assert slept == [3]


def test_backoff_adds_jitter_on_top_of_1_2_4():
    waits = {attempt: {http._retry_wait(attempt, None) for _ in range(30)} for attempt in (1, 2, 3)}

    for attempt, base_wait in ((1, 1), (2, 2), (3, 4)):
        assert all(base_wait <= w <= base_wait * (1 + http.JITTER_RATIO) for w in waits[attempt])
        assert len(waits[attempt]) > 1


@pytest.mark.parametrize(("status", "cls"), [(403, Blocked), (404, NotFound), (400, HttpError)])
def test_http_error_carries_the_status(server, status, cls):
    base, plan, _ = server
    plan["/x"] = [status]
    with HttpClient(per_second=50) as client, pytest.raises(cls) as info:
        client.get_json(f"{base}/x")

    assert info.value.status == status


def test_connection_error_has_no_status(no_backoff):
    with HttpClient(per_second=50) as client, pytest.raises(HttpError) as info:
        client.get_json("http://127.0.0.1:9/x")

    assert info.value.status is None


@pytest.mark.parametrize("status", [404, 410])
def test_endpoint_must_exist_turns_not_found_into_endpoint_gone(server, status):
    base, plan, _ = server
    plan["/list"] = [status]
    with HttpClient(per_second=50) as client, pytest.raises(EndpointGone) as info:
        with http.endpoint_must_exist("some/extractor.py"):
            client.get_json(f"{base}/list", {"crtfc_key": SECRET})

    assert isinstance(info.value, NonRetryableError)
    assert "some/extractor.py" in str(info.value) and SECRET not in str(info.value)


def test_endpoint_must_exist_leaves_other_failures_alone(server, no_backoff):
    base, plan, _ = server
    plan["/list"] = [503]
    with HttpClient(per_second=50) as client, pytest.raises(HttpError) as info:
        with http.endpoint_must_exist("some/extractor.py"):
            client.get_json(f"{base}/list")

    assert not isinstance(info.value, NonRetryableError)
