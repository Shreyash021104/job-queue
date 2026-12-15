"""API tokens: admin vs read-only roles, open mode, startup safety checks,
and a guard that every route is protected."""
import base64
import hashlib
import re

import pytest
from fastapi.testclient import TestClient

from app import api
from app.auth import Auth, AuthConfigError, check_startup, generate_token, is_loopback

ADMIN = "admin-" + "a" * 20
READ = "read-" + "r" * 20
H_ADMIN = {"Authorization": f"Bearer {ADMIN}"}
H_READ = {"Authorization": f"Bearer {READ}"}


@pytest.fixture(scope="module")
def raw_client():
    with TestClient(api.app) as c:
        yield c


@pytest.fixture
def client(raw_client, monkeypatch):
    monkeypatch.setattr(api, "AUTH", Auth((ADMIN,), (READ,)))
    return raw_client


# ── the Auth object ───────────────────────────────────────────────────────
def test_role_for_tokens():
    a = Auth.from_strings(f" {ADMIN} , other-admin-token-xyz ", READ)
    assert a.enabled
    assert a.role_for(ADMIN) == "admin"
    assert a.role_for("other-admin-token-xyz") == "admin"   # rotation: two admin tokens
    assert a.role_for(READ) == "read"
    assert a.role_for("nope") is None
    assert a.role_for(ADMIN[:-1]) is None                   # prefix is not enough
    assert a.role_for("") is None and a.role_for(None) is None


def test_open_mode_grants_admin():
    a = Auth.from_strings("", "")
    assert not a.enabled and a.role_for(None) == "admin"


def test_generated_tokens_are_long_and_unique():
    t1, t2 = generate_token(), generate_token()
    assert t1 != t2 and len(t1) >= 40
    Auth((t1,), (t2,)).validate()


@pytest.mark.parametrize("admin,read,msg", [
    ("short", "", "at least 16"),
    (ADMIN, ADMIN, "both"),
    ("", READ, "nobody could make changes"),
])
def test_validate_rejects_bad_config(admin, read, msg):
    with pytest.raises(AuthConfigError, match=msg):
        Auth.from_strings(admin, read).validate()


def test_startup_refuses_open_mode_on_public_interface():
    open_auth = Auth()
    assert "OFF" in check_startup(open_auth, "127.0.0.1", False)
    assert "OFF" in check_startup(open_auth, "localhost", False)
    with pytest.raises(AuthConfigError, match="refusing"):
        check_startup(open_auth, "0.0.0.0", False)
    assert "ALLOW_NO_AUTH" in check_startup(open_auth, "0.0.0.0", True)
    assert "auth: on" in check_startup(Auth((ADMIN,), (READ,)), "0.0.0.0", False)


def test_is_loopback():
    assert is_loopback("127.0.0.1") and is_loopback("::1") and is_loopback("localhost")
    assert not is_loopback("0.0.0.0") and not is_loopback("10.0.0.5") and not is_loopback("example.com")


# ── over HTTP ─────────────────────────────────────────────────────────────
def test_missing_or_bad_token_is_401(client):
    r = client.get("/api/stats")
    assert r.status_code == 401 and r.headers["www-authenticate"] == "Bearer"
    assert client.get("/api/stats", headers={"Authorization": "Bearer wrong"}).status_code == 401
    assert client.post("/jobs", json={"task": "echo"}).status_code == 401
    assert client.get("/api/stats", headers={"Authorization": f"Basic {ADMIN}"}).status_code == 401


def test_read_token_can_view_but_not_change(client, store, q):
    job = store.enqueue("echo", {}, queue=q)
    assert client.get("/api/whoami", headers=H_READ).json() == {"role": "read", "auth_enabled": True}
    assert client.get("/api/stats", headers=H_READ).status_code == 200
    assert client.get(f"/jobs/{job['id']}", headers=H_READ).status_code == 200
    assert client.get("/api/schedules", headers=H_READ).status_code == 200

    r = client.post("/jobs", json={"task": "echo", "queue": q}, headers=H_READ)
    assert r.status_code == 403 and "read-only" in r.json()["detail"]
    assert client.post(f"/jobs/{job['id']}/retry", headers=H_READ).status_code == 403
    assert client.post("/schedules", headers=H_READ,
                       json={"name": "ro-test", "cron": "@daily", "task": "echo"}).status_code == 403
    assert client.delete("/schedules/anything", headers=H_READ).status_code == 403
    store.complete(job["id"], {})


def test_admin_token_can_change(client, store, q):
    assert client.get("/api/whoami", headers=H_ADMIN).json()["role"] == "admin"
    r = client.post("/jobs", json={"task": "echo", "queue": q}, headers=H_ADMIN)
    assert r.status_code == 201
    name = "auth-" + q
    assert client.post("/schedules", headers=H_ADMIN,
                       json={"name": name, "cron": "@daily", "task": "echo", "queue": q}).status_code == 201
    assert client.delete(f"/schedules/{name}", headers=H_ADMIN).status_code == 204
    store.complete(r.json()["id"], {})


def test_open_mode_over_http(raw_client, monkeypatch):
    monkeypatch.setattr(api, "AUTH", Auth())
    assert raw_client.get("/api/whoami").json() == {"role": "admin", "auth_enabled": False}
    assert raw_client.get("/api/stats").status_code == 200


def test_public_endpoints_need_no_token(client):
    assert client.get("/healthz").json() == {"ok": True}
    r = client.get("/")
    assert r.status_code == 200 and 'id="login"' in r.text


def test_every_route_is_protected(client):
    """Guard against a future endpoint shipping without a role check: every route
    except the public allow-list must depend on require_read or require_admin,
    and every state-changing method must require admin."""
    public = {"/", "/healthz", "/openapi.json", "/docs", "/docs/oauth2-redirect", "/redoc"}
    checked = 0
    for route in api.app.routes:
        path = getattr(route, "path", "")
        if path in public or not hasattr(route, "dependant"):
            continue
        calls = {d.call for d in route.dependant.dependencies}
        methods = route.methods or set()
        if methods & {"POST", "PUT", "PATCH", "DELETE"}:
            assert api.require_admin in calls, f"{methods} {path} does not require admin"
        else:
            assert calls & {api.require_read, api.require_admin}, f"{path} is unauthenticated"
        checked += 1
    assert checked >= 13


def test_dashboard_csp_pins_the_inline_script(client):
    r = client.get("/")
    csp = r.headers["content-security-policy"]
    assert "default-src 'none'" in csp and "frame-ancestors 'none'" in csp
    script = re.search(r"<script>(.*?)</script>", r.text, re.S).group(1)
    digest = base64.b64encode(hashlib.sha256(script.encode()).digest()).decode()
    assert f"'sha256-{digest}'" in csp
    assert r.headers["x-content-type-options"] == "nosniff"
    # Dashboard pieces of the read-only mode are present.
    assert "/api/whoami" in r.text and 'class="add write"' in r.text
