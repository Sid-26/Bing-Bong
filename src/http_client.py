from __future__ import annotations

import os
import random
import time
from typing import Any

from curl_cffi import requests as cffi_requests


def jitter_sleep(min_s: float = 1.2, max_s: float = 3.8) -> None:
    """Triangular jitter produces more natural spacing than uniform delays."""
    mode = (min_s + max_s) / 2.2
    time.sleep(random.triangular(min_s, max_s, mode))


class StealthClient:
    def __init__(
        self,
        impersonate: str = "chrome",
        proxy_url: str | None = None,
        deadline: float | None = None,
    ) -> None:
        # Absolute time.monotonic() value. Requests and backoff sleeps never run past it;
        # TimeoutError is raised instead. None means no limit.
        self.deadline = deadline

        resolved_proxy = proxy_url or os.environ.get("PROXY_URL")
        proxies = (
            {"http": resolved_proxy, "https": resolved_proxy}
            if resolved_proxy
            else None
        )
        self.session = cffi_requests.Session(
            impersonate=impersonate,
            proxies=proxies,
        )
        self.session.headers.update(
            {
                "Accept": "application/json, text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.9",
            }
        )

    def __enter__(self) -> StealthClient:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    @staticmethod
    def _sleep_within(delay: float, deadline: float | None) -> None:
        """Sleep for delay seconds, or raise TimeoutError if that would pass the deadline."""
        if deadline is not None and delay >= deadline - time.monotonic():
            raise TimeoutError("Out of time while backing off")
        time.sleep(delay)

    def request_with_backoff(
        self,
        method: str,
        url: str,
        max_retries: int = 3,
        timeout: int = 15,
        deadline: float | None = None,
        **kwargs: Any,
    ) -> cffi_requests.Response:
        deadline = self.deadline if deadline is None else deadline
        last_exc: Exception | None = None
        resp: cffi_requests.Response | None = None

        for attempt in range(max_retries):
            attempt_timeout = timeout
            if deadline is not None:
                time_left = deadline - time.monotonic()
                if time_left <= 0:
                    raise TimeoutError(f"Out of time before requesting {url}")
                attempt_timeout = min(timeout, time_left)

            try:
                resp = self.session.request(method, url, timeout=attempt_timeout, **kwargs)
            except Exception as exc:
                last_exc = exc
                if attempt == max_retries - 1:
                    raise
                self._sleep_within(random.uniform(0.5, min(15.0, (2**attempt) * 1.5)), deadline)
                continue

            if resp.status_code in (429, 503):
                if attempt == max_retries - 1:
                    break  # no point sleeping when there is no next attempt
                retry_after = resp.headers.get("Retry-After")
                if retry_after and retry_after.isdigit():
                    delay = min(30.0, float(retry_after) + random.uniform(0.5, 2.0))
                else:
                    delay = random.uniform(0.5, min(20.0, (2**attempt) * 2.0))
                self._sleep_within(delay, deadline)
                continue

            return resp

        if last_exc:
            raise last_exc
        assert resp is not None
        return resp

    def close(self) -> None:
        self.session.close()
