"""Live fetching with timeouts and bounded retries.

There is no fallback dataset. If a live source cannot be fetched after
the bounded retries, FetchError is raised and the run fails loudly.
"""

import json
import time
import urllib.error
import urllib.request

from .errors import FetchError

RETRYABLE_STATUS = {429, 500, 502, 503, 504}
USER_AGENT = "lakehouse-medallion-pipeline/0.1 (live public data pipeline)"


def _urllib_opener(url, timeout):
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read() if exc.fp is not None else b""


def fetch_bytes(url, timeout=15.0, max_attempts=3, backoff_seconds=0.5,
                opener=None, sleep=time.sleep):
    """Fetch raw bytes from a live URL with bounded retries.

    Retries apply to timeouts, connection errors and retryable HTTP
    statuses. Other HTTP errors fail immediately.
    """
    if max_attempts < 1:
        raise ValueError("max_attempts must be at least 1")
    open_url = opener or _urllib_opener
    last_problem = "no attempt made"
    for attempt in range(1, max_attempts + 1):
        try:
            status, body = open_url(url, timeout)
        except (urllib.error.URLError, TimeoutError, OSError) as exc:
            last_problem = f"connection error: {exc}"
        else:
            if status == 200:
                return body
            last_problem = f"HTTP {status}"
            if status not in RETRYABLE_STATUS:
                raise FetchError(f"GET {url} failed with HTTP {status}")
        if attempt < max_attempts:
            sleep(backoff_seconds * attempt)
    raise FetchError(
        f"GET {url} failed after {max_attempts} attempts: {last_problem}"
    )


def parse_json(body, url):
    """Parse a fetched body as JSON, failing loudly on malformed input."""
    try:
        return json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise FetchError(f"GET {url} returned malformed JSON: {exc}") from exc
