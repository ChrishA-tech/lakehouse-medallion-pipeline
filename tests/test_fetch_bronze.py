"""Fetch retry, error and bronze immutability tests."""

import urllib.error
from datetime import datetime, timezone
from pathlib import Path

import pytest

from lakehouse.bronze import land_bronze, payload_hash, verify_bronze
from lakehouse.errors import BronzeCorruptionError, FetchError
from lakehouse.fetch import fetch_bytes, parse_json

MOMENT = datetime(2026, 12, 15, 12, 0, tzinfo=timezone.utc)


def test_fetch_retries_then_succeeds():
    attempts = []

    def opener(url, timeout):
        attempts.append(url)
        if len(attempts) < 3:
            return 503, b"busy"
        return 200, b"{}"

    body = fetch_bytes("https://example.test/data", opener=opener,
                       sleep=lambda seconds: None)
    assert body == b"{}"
    assert len(attempts) == 3


def test_fetch_http_error_fails_without_retry():
    calls = []

    def opener(url, timeout):
        calls.append(url)
        return 404, b"missing"

    with pytest.raises(FetchError, match="HTTP 404"):
        fetch_bytes("https://example.test/data", opener=opener,
                    sleep=lambda seconds: None)
    assert len(calls) == 1


def test_fetch_connection_error_exhausts_retries():
    def opener(url, timeout):
        raise urllib.error.URLError("timed out")

    with pytest.raises(FetchError, match="after 3 attempts"):
        fetch_bytes("https://example.test/data", opener=opener,
                    sleep=lambda seconds: None)


def test_fetch_refuses_bad_attempt_count():
    with pytest.raises(ValueError):
        fetch_bytes("https://example.test/data", max_attempts=0)


def test_parse_json_raises_on_malformed_body():
    with pytest.raises(FetchError, match="malformed JSON"):
        parse_json(b"not json", "https://example.test/data")
    assert parse_json(b'{"a": 1}', "https://example.test/data") == {"a": 1}


def test_bronze_landing_is_immutable_and_idempotent(tmp_path):
    body = b'{"live": true}'
    first = land_bronze(body, "source_a", "https://example.test/a", tmp_path,
                        "v1", ingested_at=MOMENT)
    second = land_bronze(body, "source_a", "https://example.test/a", tmp_path,
                         "v1", ingested_at=MOMENT)
    assert first.payload_hash == payload_hash(body)
    assert first.already_landed is False
    assert second.already_landed is True
    assert first.payload_path == second.payload_path
    assert Path(first.payload_path).read_bytes() == body
    manifest = Path(first.payload_path.replace(".json", ".meta.json"))
    assert manifest.exists()
    assert verify_bronze(first.payload_path, first.payload_hash) is True


def test_bronze_corruption_is_detected(tmp_path):
    record = land_bronze(b'{"live": true}', "source_a", "https://example.test/a",
                         tmp_path, "v1", ingested_at=MOMENT)
    Path(record.payload_path).write_bytes(b'{"live": false}')
    with pytest.raises(BronzeCorruptionError, match="hash mismatch"):
        verify_bronze(record.payload_path, record.payload_hash)
    with pytest.raises(BronzeCorruptionError, match="missing"):
        verify_bronze(tmp_path / "nope.json", record.payload_hash)


def test_bronze_refuses_empty_payload(tmp_path):
    with pytest.raises(ValueError, match="empty"):
        land_bronze(b"", "source_a", "https://example.test/a", tmp_path, "v1")
