"""Регрессионные тесты безопасности funnel_bot (04.12.2026)."""
import hashlib
import hmac
import json
from unittest.mock import AsyncMock

from fastapi.testclient import TestClient

import main as app_main


def test_docs_and_openapi_disabled():
    client = TestClient(app_main.app)
    for path in ("/docs", "/redoc", "/openapi.json"):
        r = client.get(path)
        assert r.status_code == 404, f"{path} вернул {r.status_code}"


def test_tribute_webhook_rejects_missing_or_invalid_signature(monkeypatch):
    called = AsyncMock()
    monkeypatch.setattr(app_main.handlers, "handle_tribute_purchase", called)
    monkeypatch.setenv("TRIBUTE_API_KEY", "test-tribute-secret-key")
    monkeypatch.setattr(app_main, "TRIBUTE_API_KEY", "test-tribute-secret-key")

    payload = {"name": "new_digital_product", "payload": {"telegram_user_id": 123456}}
    client = TestClient(app_main.app)

    # Без заголовка подписи → 403
    r1 = client.post("/tribute_webhook", json=payload)
    assert r1.status_code == 403
    assert called.call_count == 0

    # Неверная подпись → 403
    r2 = client.post("/tribute_webhook", json=payload, headers={"trbt-signature": "deadbeef"})
    assert r2.status_code == 403
    assert called.call_count == 0

    # Пустой TRIBUTE_API_KEY → fail-closed 403
    monkeypatch.setenv("TRIBUTE_API_KEY", "")
    monkeypatch.setattr(app_main, "TRIBUTE_API_KEY", "")
    r3 = client.post("/tribute_webhook", json=payload, headers={"trbt-signature": "anything"})
    assert r3.status_code == 403
    assert called.call_count == 0
    monkeypatch.setenv("TRIBUTE_API_KEY", "test-tribute-secret-key")
    monkeypatch.setattr(app_main, "TRIBUTE_API_KEY", "test-tribute-secret-key")

    # Валидная HMAC-подпись → 200 и вызов обработчика
    body = json.dumps(payload).encode("utf-8")
    sig = hmac.new(b"test-tribute-secret-key", body, hashlib.sha256).hexdigest()
    r4 = client.post(
        "/tribute_webhook",
        content=body,
        headers={"Content-Type": "application/json", "trbt-signature": sig},
    )
    assert r4.status_code == 200
    assert called.call_count == 1


def test_track_rejects_unknown_label_and_escapes_rows(monkeypatch):
    incr = AsyncMock()
    monkeypatch.setattr(app_main._stats, "incr_async", incr)
    client = TestClient(app_main.app)

    # XSS в label не попадает в счётчики вообще (строгий белый список LINK_LABELS)
    r = client.post("/track", json={"event": "click", "label": "<img src=x onerror=alert(1)>"})
    assert r.status_code == 200
    assert incr.call_count == 0

    # Невалидный source сводится к "other"
    r2 = client.post("/track", json={"event": "pageview", "source": "<script>alert(1)</script>"})
    assert r2.status_code == 200
    keys = [c.args[0] for c in incr.call_args_list]
    assert "pv" in keys
    assert "src:other" in keys
    assert not any("<script>" in k for k in keys)

    # Даже если в хранилище уже лежат старые неэкранированные ключи — _rows экранирует HTML
    rendered = app_main._rows({"<img src=x onerror=alert(1)>": 5}, 5, "#000")
    assert "<img" not in rendered
    assert "&lt;img" in rendered


def test_dashboard_fail_closed_when_token_empty(monkeypatch):
    monkeypatch.delenv("DASHBOARD_TOKEN", raising=False)
    monkeypatch.setattr(app_main, "DASHBOARD_TOKEN", "")
    client = TestClient(app_main.app)
    assert client.get("/dashboard").status_code == 403
    assert client.get("/dashboard?token=").status_code == 403
