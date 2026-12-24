"""Standard-library HTTP client for public exchange REST endpoints.

Strictly supports unauthenticated public GET requests with per-host rate
limiting and exponential backoff on HTTP 429/5xx or transient network errors.
"""

from __future__ import annotations

import json
import logging
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any

LOGGER = logging.getLogger("data_collector.http")

DEFAULT_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) MarketDataCollector/1.0",
    "Accept": "application/json",
}

# Conservative minimum delay (seconds) between consecutive requests per host.
HOST_MIN_INTERVAL_S: dict[str, float] = {
    "fapi.binance.com": 0.25,
    "api.bybit.com": 0.12,
    "www.okx.com": 0.12,
    "api.bitget.com": 0.12,
    "api.gateio.ws": 0.15,
}


class HttpError(RuntimeError):
    """Raised when a public HTTP GET request fails after retries."""


class HttpClient:
    """Rate-limited, retrying HTTP GET client using only Python stdlib."""

    def __init__(
        self,
        timeout_s: float = 20.0,
        max_attempts: int = 3,
        base_backoff_s: float = 1.0,
        host_intervals: dict[str, float] | None = None,
        sleep_fn=time.sleep,
        monotonic_fn=time.monotonic,
    ) -> None:
        self.timeout_s = timeout_s
        self.max_attempts = max(1, max_attempts)
        self.base_backoff_s = base_backoff_s
        self.host_intervals = dict(HOST_MIN_INTERVAL_S)
        if host_intervals:
            self.host_intervals.update(host_intervals)
        self._last_request_by_host: dict[str, float] = {}
        self._sleep = sleep_fn
        self._monotonic = monotonic_fn

    def _throttle(self, host: str) -> None:
        min_interval = self.host_intervals.get(host, 0.15)
        if min_interval <= 0:
            return
        last = self._last_request_by_host.get(host)
        now = self._monotonic()
        if last is not None:
            wait = min_interval - (now - last)
            if wait > 0:
                self._sleep(wait)
        self._last_request_by_host[host] = self._monotonic()

    def get_json(self, url: str, params: dict[str, Any] | None = None) -> Any:
        """Perform a public HTTP GET request and decode JSON with retries."""
        if params:
            clean = {k: str(v) for k, v in params.items() if v is not None}
            query = urllib.parse.urlencode(clean)
            sep = "&" if "?" in url else "?"
            full_url = f"{url}{sep}{query}" if query else url
        else:
            full_url = url

        host = urllib.parse.urlparse(full_url).netloc
        last_err: Exception | None = None

        for attempt in range(1, self.max_attempts + 1):
            self._throttle(host)
            req = urllib.request.Request(full_url, headers=DEFAULT_HEADERS, method="GET")
            try:
                with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                    raw = resp.read().decode("utf-8")
                    return json.loads(raw)
            except urllib.error.HTTPError as exc:
                last_err = exc
                status = exc.code
                retryable = status == 429 or 500 <= status < 600
                if not retryable or attempt >= self.max_attempts:
                    body_snippet = ""
                    try:
                        body_snippet = exc.read().decode("utf-8", errors="replace")[:200]
                    except Exception:
                        pass
                    raise HttpError(f"HTTP {status} for {full_url}: {body_snippet}") from exc

                retry_after = exc.headers.get("Retry-After") if exc.headers else None
                if retry_after and retry_after.isdigit():
                    delay = float(retry_after)
                else:
                    delay = self.base_backoff_s * (2 ** (attempt - 1))
                LOGGER.warning(
                    "HTTP %d on %s (attempt %d/%d); sleeping %.1fs",
                    status,
                    full_url,
                    attempt,
                    self.max_attempts,
                    delay,
                )
                self._sleep(delay)
            except (urllib.error.URLError, TimeoutError, OSError, json.JSONDecodeError) as exc:
                last_err = exc
                if attempt >= self.max_attempts:
                    raise HttpError(f"Request failed for {full_url}: {exc}") from exc
                delay = self.base_backoff_s * (2 ** (attempt - 1))
                LOGGER.warning(
                    "Transient error on %s (attempt %d/%d): %s; sleeping %.1fs",
                    full_url,
                    attempt,
                    self.max_attempts,
                    exc,
                    delay,
                )
                self._sleep(delay)

        raise HttpError(f"Request failed for {full_url}: {last_err}")
