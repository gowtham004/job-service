from fastapi.testclient import TestClient

import app.main as main_module
import app.security as security_module
from app.config import settings

unauth_client = TestClient(main_module.app)


def _clear_test_bucket(api_key: str) -> None:
    security_module.get_redis_client().delete(
        security_module.build_rate_limit_key(api_key)
    )


def test_probes_do_not_require_api_key():
    assert unauth_client.get("/health").status_code == 200
    assert unauth_client.get("/ready").status_code == 200


def test_missing_api_key_returns_401():
    resp = unauth_client.get("/v1/jobs")
    assert resp.status_code == 401
    assert resp.json()["detail"] == "Missing API key"


def test_invalid_api_key_returns_401():
    resp = unauth_client.get("/v1/jobs", headers={"X-API-Key": "wrong-key"})
    assert resp.status_code == 401
    assert resp.json()["detail"] == "Invalid API key"


def test_valid_api_key_sets_ratelimit_headers():
    _clear_test_bucket(settings.api_key)
    try:
        resp = unauth_client.get(
            "/v1/jobs", headers={"X-API-Key": settings.api_key}
        )
        assert resp.status_code == 200
        assert resp.headers["X-RateLimit-Limit"] == str(settings.rate_limit_requests)
        assert int(resp.headers["X-RateLimit-Remaining"]) == (
            settings.rate_limit_requests - 1
        )
    finally:
        _clear_test_bucket(settings.api_key)


def test_rate_limit_returns_429_with_retry_after(monkeypatch):
    monkeypatch.setattr(settings, "rate_limit_requests", 2)
    monkeypatch.setattr(settings, "rate_limit_window_seconds", 60)
    _clear_test_bucket(settings.api_key)
    headers = {"X-API-Key": settings.api_key}
    try:
        assert unauth_client.get("/v1/jobs", headers=headers).status_code == 200
        assert unauth_client.get("/v1/jobs", headers=headers).status_code == 200
        blocked = unauth_client.get("/v1/jobs", headers=headers)
        assert blocked.status_code == 429
        assert int(blocked.headers["Retry-After"]) >= 1
        assert blocked.headers["X-RateLimit-Remaining"] == "0"
    finally:
        _clear_test_bucket(settings.api_key)
