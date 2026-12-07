import time
from types import SimpleNamespace

import pytest

import http_client
from http_client import StealthClient


class _FakeSession:
    """Replaces the curl_cffi session: hands out canned responses and records each timeout."""

    def __init__(self, responses):
        self.responses = list(responses)
        self.timeouts = []

    def request(self, method, url, timeout=None, **kwargs):
        self.timeouts.append(timeout)
        return self.responses.pop(0)

    def close(self):
        pass


def _resp(status, headers=None):
    return SimpleNamespace(status_code=status, headers=headers or {})


def _client(responses, deadline=None):
    client = StealthClient(deadline=deadline)
    client.session.close()
    client.session = _FakeSession(responses)
    return client


@pytest.fixture
def sleeps(monkeypatch):
    """Record backoff sleeps instead of waiting; the monotonic clock stays real."""
    recorded = []
    monkeypatch.setattr(
        http_client, "time", SimpleNamespace(sleep=recorded.append, monotonic=time.monotonic)
    )
    return recorded


def test_request_never_starts_once_the_deadline_has_passed():
    client = _client([_resp(200)], deadline=time.monotonic() - 1)

    with pytest.raises(TimeoutError):
        client.request_with_backoff("GET", "https://example.com")

    assert client.session.timeouts == []


def test_request_timeout_is_capped_to_the_time_left():
    client = _client([_resp(200)], deadline=time.monotonic() + 3)

    assert client.request_with_backoff("GET", "https://example.com").status_code == 200

    assert 0 < client.session.timeouts[0] <= 3  # not the usual 15 s


def test_backoff_that_would_pass_the_deadline_raises_instead_of_sleeping(sleeps):
    client = _client([_resp(429, {"Retry-After": "30"})], deadline=time.monotonic() + 5)

    with pytest.raises(TimeoutError):
        client.request_with_backoff("GET", "https://example.com")

    assert sleeps == []
    assert len(client.session.timeouts) == 1


def test_without_a_deadline_it_still_retries_after_a_429(sleeps):
    client = _client([_resp(429), _resp(200)])

    assert client.request_with_backoff("GET", "https://example.com").status_code == 200

    assert len(sleeps) == 1
    assert client.session.timeouts == [15, 15]


def test_no_sleep_after_the_final_attempt(sleeps):
    client = _client([_resp(429), _resp(429), _resp(429)])

    assert client.request_with_backoff("GET", "https://example.com").status_code == 429

    assert len(sleeps) == 2  # between the three attempts, not after the last
