"""Black-box smoke tests for the QuickCart API.

Set QUICKCART_BASE_URL to enable them, for example http://127.0.0.1:8000.
Without a target, tests are explicitly SKIPPED (never reported as passing).
"""

from __future__ import annotations

import json
import os
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import pytest

pytestmark = pytest.mark.integration


def _base_url() -> str:
    return os.getenv("QUICKCART_BASE_URL", "").strip().rstrip("/")


def _get_json(path: str):
    base_url = _base_url()
    if not base_url:
        pytest.skip("QUICKCART_BASE_URL is not set; start the integrated API and configure its base URL to run this test.")

    request = Request(base_url + path, headers={"Accept": "application/json"}, method="GET")
    try:
        with urlopen(request, timeout=5) as response:
            status = response.status
            content_type = response.headers.get("Content-Type", "")
            body = response.read()
    except HTTPError as exc:
        pytest.fail(f"GET {path} returned HTTP {exc.code}: {exc.read(500).decode('utf-8', errors='replace')}")
    except (URLError, TimeoutError) as exc:
        pytest.fail(f"Could not reach QuickCart API at {base_url}: {exc}")

    assert 200 <= status < 300, f"GET {path} returned unexpected status {status}"
    assert "json" in content_type.lower(), f"GET {path} should return JSON, got Content-Type={content_type!r}"
    try:
        return json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        pytest.fail(f"GET {path} returned an invalid JSON body: {exc}")


@pytest.mark.integration
def test_health_endpoint_returns_json() -> None:
    payload = _get_json("/api/v1/health")
    assert isinstance(payload, (dict, list))


@pytest.mark.integration
def test_stores_endpoint_returns_json() -> None:
    payload = _get_json("/api/v1/stores")
    assert isinstance(payload, (dict, list))
