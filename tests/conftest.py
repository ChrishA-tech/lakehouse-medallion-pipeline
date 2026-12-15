"""Tiny test-only fixtures. These are never project data or metrics."""

import copy
import json

import pytest

# Test-only payload shaped like the live Open-Meteo response.
WEATHER_FIXTURE = {
    "latitude": 53.41,
    "longitude": -2.98,
    "hourly_units": {
        "time": "iso8601",
        "temperature_2m": "\u00b0C",
        "precipitation": "mm",
    },
    "hourly": {
        "time": [
            "2026-12-15T00:00",
            "2026-12-15T01:00",
            "2026-12-15T02:00",
            "2026-12-16T00:00",
        ],
        "temperature_2m": [10.0, 12.0, 11.0, 8.0],
        "precipitation": [0.0, 1.5, 0.5, 2.0],
    },
}

# Test-only payload shaped like the live GOV.UK response.
HOLIDAY_FIXTURE = {
    "england-and-wales": {
        "division": "england-and-wales",
        "events": [
            {
                "title": "Test Day",
                "date": "2026-12-15",
                "notes": "",
                "bunting": True,
            },
            {
                "title": "Later Day",
                "date": "2026-12-25",
                "notes": "",
                "bunting": False,
            },
        ],
    }
}


@pytest.fixture
def weather_payload():
    return copy.deepcopy(WEATHER_FIXTURE)


@pytest.fixture
def holiday_payload():
    return copy.deepcopy(HOLIDAY_FIXTURE)


@pytest.fixture
def fake_fetcher():
    """Return test-only bytes per URL, standing in for the live fetch."""
    bodies = {
        "open-meteo": json.dumps(WEATHER_FIXTURE).encode("utf-8"),
        "bank-holidays": json.dumps(HOLIDAY_FIXTURE).encode("utf-8"),
    }

    def fetch(url):
        for marker, body in bodies.items():
            if marker in url:
                return body
        raise AssertionError(f"unexpected URL in test: {url}")

    return fetch
