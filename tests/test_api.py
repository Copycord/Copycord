"""
FastAPI endpoint tests for the Copycord admin API.

These tests use httpx AsyncClient to exercise endpoints that don't
require live Discord connections. WebSocket control commands are mocked.
"""
import os
import tempfile
from unittest.mock import AsyncMock

import pytest

# Environment must be set before the app is imported.
_tmpdir = tempfile.mkdtemp()
os.environ["DATA_DIR"] = _tmpdir
os.environ["DB_PATH"] = os.path.join(_tmpdir, "test.db")
os.environ["LOG_LEVEL"] = "WARNING"

# Importing the app runs its module-level init (DB, schema).
from copycord.admin.app import app, db  # noqa: E402

from httpx import AsyncClient, ASGITransport


@pytest.fixture()
def client(monkeypatch):
    """Provide an httpx AsyncClient against the test app, sending what the dashboard sends,
    logged in."""
    from copycord.admin import auth

    monkeypatch.setattr(auth, "ADMIN_PASSWORD", "pw")
    transport = ASGITransport(app=app)
    return AsyncClient(
        transport=transport,
        base_url="http://test",
        headers={"Origin": "http://test", "X-Copycord-CSRF": "1"},
        cookies={auth.ADMIN_COOKIE_NAME: auth.make_session_token()},
    )


@pytest.fixture(autouse=True)
def _mock_ws(monkeypatch):
    """Ensure all WebSocket control commands return a safe mock."""
    import copycord.admin.app as app_mod
    mock = AsyncMock(return_value={"ok": True, "running": False, "status": "stopped"})
    monkeypatch.setattr(app_mod, "_ws_cmd", mock)


@pytest.fixture(autouse=True)
def _clean_db():
    """Clean event_logs and guild_mappings between tests."""
    yield
    try:
        db.clear_event_logs()
        for m in db.list_guild_mappings():
            db.delete_guild_mapping(m["mapping_id"])
    except Exception:
        pass


# Health

class TestHealth:

    @pytest.mark.asyncio
    async def test_health_ok(self, client):
        resp = await client.get("/health")
        assert resp.status_code == 200
        assert resp.text == "ok"


# Event logs API

class TestEventLogsAPI:

    @pytest.mark.asyncio
    async def test_add_and_get(self, client):
        resp = await client.post(
            "/api/event-logs",
            json={
                "event_type": "channel_create",
                "details": "Created #general",
                "guild_id": 111,
                "guild_name": "Test Guild",
            },
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["ok"] is True
        assert "log_id" in body

        resp = await client.get("/api/event-logs")
        body = resp.json()
        assert body["total"] == 1
        assert body["logs"][0]["event_type"] == "channel_create"

    @pytest.mark.asyncio
    async def test_filter_by_type(self, client):
        await client.post("/api/event-logs", json={"event_type": "A", "details": "x"})
        await client.post("/api/event-logs", json={"event_type": "B", "details": "y"})

        resp = await client.get("/api/event-logs", params={"event_type": "A"})
        body = resp.json()
        assert body["total"] == 1
        assert body["logs"][0]["event_type"] == "A"

    @pytest.mark.asyncio
    async def test_delete_single(self, client):
        resp = await client.post("/api/event-logs", json={"event_type": "x", "details": "d"})
        log_id = resp.json()["log_id"]

        resp = await client.delete(f"/api/event-logs/{log_id}")
        assert resp.status_code == 200
        assert resp.json()["ok"] is True

        resp = await client.get("/api/event-logs")
        assert resp.json()["total"] == 0

    @pytest.mark.asyncio
    async def test_delete_bulk(self, client):
        r1 = await client.post("/api/event-logs", json={"event_type": "x", "details": "a"})
        r2 = await client.post("/api/event-logs", json={"event_type": "x", "details": "b"})
        await client.post("/api/event-logs", json={"event_type": "x", "details": "c"})

        resp = await client.post(
            "/api/event-logs/delete-bulk",
            json={"ids": [r1.json()["log_id"], r2.json()["log_id"]]},
        )
        assert resp.status_code == 200
        assert resp.json()["deleted"] == 2

        resp = await client.get("/api/event-logs")
        assert resp.json()["total"] == 1

    @pytest.mark.asyncio
    async def test_clear_all(self, client):
        await client.post("/api/event-logs", json={"event_type": "x", "details": "a"})
        await client.post("/api/event-logs", json={"event_type": "x", "details": "b"})

        resp = await client.delete("/api/event-logs")
        assert resp.status_code == 200
        assert resp.json()["deleted"] == 2

    @pytest.mark.asyncio
    async def test_get_event_log_types(self, client):
        await client.post("/api/event-logs", json={"event_type": "alpha", "details": ""})
        await client.post("/api/event-logs", json={"event_type": "beta", "details": ""})

        resp = await client.get("/api/event-log-types")
        assert resp.status_code == 200
        body = resp.json()
        assert body["ok"] is True
        assert "alpha" in body["types"]
        assert "beta" in body["types"]

# Guild mappings API

class TestGuildMappingsAPI:

    @pytest.mark.asyncio
    async def test_delete_mapping(self, client):
        mid = db.upsert_guild_mapping(
            mapping_id=None,
            mapping_name="API Test",
            original_guild_id=111,
            original_guild_name="Host",
            original_guild_icon_url=None,
            cloned_guild_id=222,
            cloned_guild_name="Clone",
        )

        resp = await client.get("/api/guild-mappings")
        assert len(resp.json()["mappings"]) == 1

        resp = await client.delete(f"/api/guild-mappings/{mid}")
        assert resp.status_code == 200
        assert resp.json()["ok"] is True

        resp = await client.get("/api/guild-mappings")
        assert resp.json()["mappings"] == []

    @pytest.mark.asyncio
    async def test_retired_setting_key_loads_and_saves(self, client):
        """A mapping stored with the removed DB_CLEANUP_MSG setting still lists, resolves and saves."""
        from types import SimpleNamespace

        from copycord.common.common_helpers import resolve_mapping_settings
        from copycord.common.config import Config

        mid = db.upsert_guild_mapping(
            mapping_id=None,
            mapping_name="Legacy",
            original_guild_id=555,
            original_guild_name="",
            original_guild_icon_url=None,
            cloned_guild_id=666,
            cloned_guild_name="",
            settings={"DB_CLEANUP_MSG": False, "CLONE_EMOJI": False},
        )

        resp = await client.get("/api/guild-mappings")
        assert resp.status_code == 200
        (row,) = resp.json()["mappings"]
        assert row["settings"]["CLONE_EMOJI"] is False

        cfg = SimpleNamespace(default_mapping_settings=lambda: Config.default_mapping_settings(None))
        assert "DB_CLEANUP_MSG" not in cfg.default_mapping_settings()
        eff = resolve_mapping_settings(db, cfg, original_guild_id=555, cloned_guild_id=666)
        assert eff["CLONE_EMOJI"] is False

        # Same host and clone pair as stored, so the save skips the Discord membership checks.
        resp = await client.patch(
            f"/api/guild-mappings/{mid}",
            json={
                "mapping_name": "Legacy",
                "original_guild_id": "555",
                "cloned_guild_id": "666",
                "settings": dict(row["settings"], CLONE_EMOJI=True),
            },
        )
        assert resp.status_code == 200
        assert resp.json()["ok"] is True
        assert db.get_mapping_by_id(mid)["mapping_name"] == "Legacy"
        eff = resolve_mapping_settings(db, cfg, original_guild_id=555, cloned_guild_id=666)
        assert eff["CLONE_EMOJI"] is True

    def test_send_through_proxies_defaults_off(self):
        import copycord.admin.app as app_mod

        assert app_mod.DEFAULTS["USER_TOKEN_USE_PROXIES"] is False

    @pytest.mark.asyncio
    async def test_retired_keep_online_loads_and_saves(self, client):
        """A mapping stored with the removed USER_TOKEN_KEEP_ONLINE still lists, resolves and saves."""
        from types import SimpleNamespace

        import copycord.admin.app as app_mod
        from copycord.common.common_helpers import resolve_mapping_settings
        from copycord.common.config import Config

        cfg = SimpleNamespace(default_mapping_settings=lambda: Config.default_mapping_settings(None))
        assert "USER_TOKEN_KEEP_ONLINE" not in cfg.default_mapping_settings()
        assert "USER_TOKEN_KEEP_ONLINE" not in app_mod.DEFAULTS
        assert "USER_TOKEN_KEEP_ONLINE" not in app_mod.BOOL_KEYS

        mid = db.upsert_guild_mapping(
            mapping_id=None,
            mapping_name="Keep",
            original_guild_id=575,
            original_guild_name="",
            original_guild_icon_url=None,
            cloned_guild_id=676,
            cloned_guild_name="",
            settings={"USER_TOKEN_KEEP_ONLINE": 0, "USER_TOKEN_PRESENCE": "idle"},
        )
        resp = await client.get("/api/guild-mappings")
        assert resp.status_code == 200
        (row,) = resp.json()["mappings"]
        assert row["settings"]["USER_TOKEN_PRESENCE"] == "idle"
        eff = resolve_mapping_settings(db, cfg, original_guild_id=575, cloned_guild_id=676)
        assert eff["USER_TOKEN_PRESENCE"] == "idle"

        resp = await client.patch(
            f"/api/guild-mappings/{mid}",
            json={
                "mapping_name": "Keep",
                "original_guild_id": "575",
                "cloned_guild_id": "676",
                "settings": dict(row["settings"], USER_TOKEN_PRESENCE="busy"),
            },
        )
        assert resp.status_code == 200
        assert resp.json()["ok"] is True
        eff = resolve_mapping_settings(db, cfg, original_guild_id=575, cloned_guild_id=676)
        assert eff["USER_TOKEN_PRESENCE"] == "busy"

    @pytest.mark.asyncio
    async def test_presence_rotate_defaults_off_and_round_trips(self, client):
        from types import SimpleNamespace

        import copycord.admin.app as app_mod
        from copycord.common.common_helpers import resolve_mapping_settings
        from copycord.common.config import Config

        cfg = SimpleNamespace(default_mapping_settings=lambda: Config.default_mapping_settings(None))
        assert cfg.default_mapping_settings()["USER_TOKEN_PRESENCE_ROTATE"] is False
        assert "USER_TOKEN_PRESENCE_ROTATE" in app_mod.BOOL_KEYS
        assert app_mod.DEFAULTS["USER_TOKEN_PRESENCE_ROTATE"] is False

        mid = db.upsert_guild_mapping(
            mapping_id=None,
            mapping_name="Rotate",
            original_guild_id=777,
            original_guild_name="",
            original_guild_icon_url=None,
            cloned_guild_id=888,
            cloned_guild_name="",
            settings={"USER_TOKEN_PRESENCE": "random"},
        )
        eff = resolve_mapping_settings(db, cfg, original_guild_id=777, cloned_guild_id=888)
        assert eff["USER_TOKEN_PRESENCE_ROTATE"] is False

        for on in (True, False):
            resp = await client.patch(
                f"/api/guild-mappings/{mid}",
                json={
                    "mapping_name": "Rotate",
                    "original_guild_id": "777",
                    "cloned_guild_id": "888",
                    "settings": {"USER_TOKEN_PRESENCE": "random", "USER_TOKEN_PRESENCE_ROTATE": on},
                },
            )
            assert resp.status_code == 200
            (row,) = (await client.get("/api/guild-mappings")).json()["mappings"]
            assert row["settings"]["USER_TOKEN_PRESENCE_ROTATE"] is on
            eff = resolve_mapping_settings(db, cfg, original_guild_id=777, cloned_guild_id=888)
            assert eff["USER_TOKEN_PRESENCE_ROTATE"] is on

    @pytest.mark.asyncio
    async def test_toggle_status(self, client):
        mid = db.upsert_guild_mapping(
            mapping_id=None,
            mapping_name="Toggle Test",
            original_guild_id=333,
            original_guild_name="",
            original_guild_icon_url=None,
            cloned_guild_id=444,
            cloned_guild_name="",
        )

        # Toggle to paused
        resp = await client.post(f"/api/guild-mappings/{mid}/toggle-status")
        assert resp.status_code == 200
        body = resp.json()
        assert body["ok"] is True
        assert body["status"] == "paused"

        # Toggle back to active
        resp = await client.post(f"/api/guild-mappings/{mid}/toggle-status")
        body = resp.json()
        assert body["status"] == "active"

# Mapping user tokens API

class TestMappingUserTokensAPI:

    def _make_mapping(self, settings=None):
        return db.upsert_guild_mapping(
            mapping_id=None,
            mapping_name="UT API",
            original_guild_id=111,
            original_guild_name="",
            original_guild_icon_url=None,
            cloned_guild_id=222,
            cloned_guild_name="",
            settings=settings,
        )

    @pytest.mark.asyncio
    async def test_add_validates_and_masks(self, client, monkeypatch):
        import copycord.admin.app as app_mod
        monkeypatch.setattr(
            app_mod, "_selfbot_in_guild", AsyncMock(return_value=True)
        )
        monkeypatch.setattr(
            app_mod,
            "_selfbot_identity",
            AsyncMock(return_value={"id": "999", "username": "tester"}),
        )
        mid = self._make_mapping()

        secret = "supersecrettoken1234"
        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens",
            json={"token": secret, "label": "acct"},
        )
        assert resp.status_code == 200
        tok = resp.json()["token"]
        assert tok["username"] == "tester"
        assert tok["enabled"] is True
        # Full token is never returned to the client.
        assert secret not in str(resp.json())
        assert tok["token_masked"].startswith("supers")

        # Listing also returns it masked.
        resp = await client.get(f"/api/guild-mappings/{mid}/user-tokens")
        toks = resp.json()["tokens"]
        assert len(toks) == 1
        assert secret not in str(toks)

    @pytest.mark.asyncio
    async def test_add_rejects_account_not_in_clone(self, client, monkeypatch):
        import copycord.admin.app as app_mod
        monkeypatch.setattr(
            app_mod, "_selfbot_in_guild", AsyncMock(return_value=False)
        )
        mid = self._make_mapping()
        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens", json={"token": "bad"}
        )
        assert resp.status_code == 400
        assert resp.json()["ok"] is False
        # Nothing was stored.
        resp = await client.get(f"/api/guild-mappings/{mid}/user-tokens")
        assert resp.json()["tokens"] == []

    @pytest.mark.asyncio
    async def test_toggle_and_delete(self, client, monkeypatch):
        import copycord.admin.app as app_mod
        monkeypatch.setattr(
            app_mod, "_selfbot_in_guild", AsyncMock(return_value=True)
        )
        monkeypatch.setattr(
            app_mod, "_selfbot_identity", AsyncMock(return_value=None)
        )
        mid = self._make_mapping()
        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens",
            json={"token": "tok12345678"},
        )
        token_id = resp.json()["token"]["id"]

        resp = await client.patch(
            f"/api/guild-mappings/{mid}/user-tokens/{token_id}",
            json={"enabled": False},
        )
        assert resp.status_code == 200
        assert resp.json()["token"]["enabled"] is False

        resp = await client.delete(
            f"/api/guild-mappings/{mid}/user-tokens/{token_id}"
        )
        assert resp.status_code == 200
        assert resp.json()["ok"] is True

        resp = await client.get(f"/api/guild-mappings/{mid}/user-tokens")
        assert resp.json()["tokens"] == []

    @pytest.mark.asyncio
    async def test_bulk_add_dedupes_and_adds(self, client, monkeypatch):
        import copycord.admin.app as app_mod
        monkeypatch.setattr(
            app_mod, "_selfbot_in_guild", AsyncMock(return_value=True)
        )
        monkeypatch.setattr(
            app_mod,
            "_selfbot_identity",
            AsyncMock(return_value={"id": "1", "username": "u"}),
        )
        mid = self._make_mapping()
        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/bulk",
            json={"tokens": "tokaaaaaaaa\ntokbbbbbbbb\n  \ntokaaaaaaaa"},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["ok"] is True
        # Blank + duplicate line collapse to two unique tokens.
        assert body["total"] == 2
        assert body["added"] == 2

        resp = await client.get(f"/api/guild-mappings/{mid}/user-tokens")
        assert len(resp.json()["tokens"]) == 2

    @pytest.mark.asyncio
    async def test_bulk_add_marks_invalid(self, client, monkeypatch):
        import copycord.admin.app as app_mod
        async def fake_in_guild(token, gid, proxy=None):
            assert proxy == "http://proxy.test:8080"
            return token == "goodtoken1"

        monkeypatch.setattr(app_mod, "_selfbot_in_guild", fake_in_guild)
        monkeypatch.setattr(
            app_mod, "_selfbot_identity", AsyncMock(return_value=None)
        )
        mid = self._make_mapping({"USER_TOKEN_USE_PROXIES": True})
        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/bulk",
            json={"tokens": "goodtoken1\nbadtoken2"},
        )
        body = resp.json()
        assert body["added"] == 1
        statuses = sorted(r["status"] for r in body["results"])
        assert statuses == ["added", "invalid"]

    async def _add_tokens(self, client, monkeypatch, mid, tokens):
        import copycord.admin.app as app_mod
        monkeypatch.setattr(
            app_mod, "_selfbot_in_guild", AsyncMock(return_value=True)
        )
        monkeypatch.setattr(
            app_mod, "_selfbot_identity", AsyncMock(return_value=None)
        )
        ids = []
        for t in tokens:
            resp = await client.post(
                f"/api/guild-mappings/{mid}/user-tokens", json={"token": t}
            )
            ids.append(resp.json()["token"]["id"])
        return ids

    @pytest.mark.asyncio
    async def test_verify_reports_working_and_broken(self, client, monkeypatch):
        import copycord.admin.app as app_mod
        mid = self._make_mapping({"USER_TOKEN_USE_PROXIES": True})
        await self._add_tokens(
            client, monkeypatch, mid, ["goodtoken1", "badtoken22"]
        )

        # Re-check: only the first token is still a member.
        async def fake_in_guild(token, gid, proxy=None):
            assert proxy == "http://proxy.test:8080"
            return token == "goodtoken1"

        monkeypatch.setattr(app_mod, "_selfbot_in_guild", fake_in_guild)

        resp = await client.post(f"/api/guild-mappings/{mid}/user-tokens/verify")
        assert resp.status_code == 200
        body = resp.json()
        assert body["ok"] is True
        assert body["total"] == 2
        assert body["working"] == 1
        assert body["broken"] == 1
        # Full token never leaks; each result carries an id + ok flag.
        assert "goodtoken1" not in str(body)
        by_ok = {r["ok"] for r in body["results"]}
        assert by_ok == {True, False}
        assert all(r.get("id") for r in body["results"])

    @pytest.mark.asyncio
    async def test_delete_by_ids(self, client, monkeypatch):
        mid = self._make_mapping()
        ids = await self._add_tokens(
            client, monkeypatch, mid, ["tokaaaaaaaa", "tokbbbbbbbb", "tokcccccccc"]
        )

        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/delete",
            json={"ids": ids[:2]},
        )
        assert resp.status_code == 200
        assert resp.json()["deleted"] == 2

        resp = await client.get(f"/api/guild-mappings/{mid}/user-tokens")
        remaining = resp.json()["tokens"]
        assert len(remaining) == 1
        assert remaining[0]["id"] == ids[2]

    @pytest.mark.asyncio
    async def test_delete_scope_all(self, client, monkeypatch):
        mid = self._make_mapping()
        await self._add_tokens(
            client, monkeypatch, mid, ["tokaaaaaaaa", "tokbbbbbbbb"]
        )

        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/delete",
            json={"scope": "all"},
        )
        assert resp.status_code == 200
        assert resp.json()["deleted"] == 2

        resp = await client.get(f"/api/guild-mappings/{mid}/user-tokens")
        assert resp.json()["tokens"] == []

    @pytest.mark.asyncio
    async def test_delete_requires_scope_or_ids(self, client):
        mid = self._make_mapping()
        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/delete", json={}
        )
        assert resp.status_code == 400

    def _add_identities(self, mid, authors):
        for i, author in enumerate(authors):
            db.upsert_token_identity(
                mapping_id=mid,
                author_id=author,
                token_id=f"tok{i}",
                cloned_guild_id=222,
                applied_nick="Nick",
                applied_role_ids=[5],
                assigned_at=1,
            )

    def _other_mapping(self):
        return db.upsert_guild_mapping(
            mapping_id=None,
            mapping_name="UT other",
            original_guild_id=333,
            original_guild_name="",
            original_guild_icon_url=None,
            cloned_guild_id=444,
            cloned_guild_name="",
        )

    def _release_calls(self, monkeypatch, result):
        import copycord.admin.app as app_mod
        ws = AsyncMock(return_value=result)
        monkeypatch.setattr(app_mod, "_ws_cmd", ws)
        return ws

    @pytest.mark.asyncio
    async def test_release_unknown_mapping_404(self, client):
        resp = await client.post("/api/guild-mappings/nope/user-tokens/release")
        assert resp.status_code == 404

    @pytest.mark.asyncio
    async def test_release_server_running_sends_message(self, client, monkeypatch):
        mid = self._make_mapping()
        other = self._other_mapping()
        self._add_identities(mid, ["a1", "a2"])
        self._add_identities(other, ["b1"])
        ws = self._release_calls(monkeypatch, {"ok": True})

        resp = await client.post(f"/api/guild-mappings/{mid}/user-tokens/release")
        assert resp.status_code == 200
        assert resp.json() == {"ok": True, "released": 2, "reset_applied": True}
        assert ws.await_count == 1
        assert ws.await_args.args[1] == {
            "type": "release_user_tokens",
            "data": {"mapping_id": mid},
        }
        assert ws.await_args.kwargs["timeout"] > 1
        # The server owns the DB clear here; the other mapping is untouched.
        assert len(db.list_token_identities(mid)) == 2
        assert len(db.list_token_identities(other)) == 1

    @pytest.mark.asyncio
    async def test_release_server_not_running_clears_db(self, client, monkeypatch):
        mid = self._make_mapping()
        other = self._other_mapping()
        self._add_identities(mid, ["a1", "a2", "a3"])
        self._add_identities(other, ["b1"])
        self._release_calls(
            monkeypatch, {"ok": False, "running": False, "error": "refused"}
        )

        resp = await client.post(f"/api/guild-mappings/{mid}/user-tokens/release")
        assert resp.status_code == 200
        assert resp.json() == {"ok": True, "released": 3, "reset_applied": False}
        assert db.list_token_identities(mid) == []
        assert len(db.list_token_identities(other)) == 1

    @pytest.mark.asyncio
    async def test_release_nothing_assigned(self, client, monkeypatch):
        mid = self._make_mapping()
        ws = self._release_calls(monkeypatch, {"ok": True})
        resp = await client.post(f"/api/guild-mappings/{mid}/user-tokens/release")
        assert resp.json()["released"] == 0
        assert ws.await_count == 0

# Version endpoint

# Role logs: <home>/logs, and the old data dir location for one release

class TestRoleLogLocations:

    @pytest.fixture()
    def places(self, monkeypatch, tmp_path):
        import copycord.admin.app as app_mod
        new, old = tmp_path / "logs", tmp_path / "old"
        new.mkdir()
        old.mkdir()
        monkeypatch.setattr(
            app_mod, "out_candidates", lambda name: [new / name, old / name]
        )
        return new, old

    @pytest.mark.asyncio
    async def test_reads_old_location(self, client, places):
        _new, old = places
        (old / "server.out").write_text("old line\n", encoding="utf-8")
        resp = await client.get("/logs/server")
        assert resp.status_code == 200
        assert "old line" in resp.text

    @pytest.mark.asyncio
    async def test_new_location_wins(self, client, places):
        new, old = places
        (old / "client.out").write_text("old line\n", encoding="utf-8")
        (new / "client.out").write_text("new line\n", encoding="utf-8")
        resp = await client.get("/logs/client")
        assert resp.status_code == 200
        assert "new line" in resp.text

    @pytest.mark.asyncio
    async def test_clear_empties_both(self, client, places):
        new, old = places
        (old / "server.out").write_text("old\n", encoding="utf-8")
        (new / "server.out").write_text("new\n", encoding="utf-8")
        resp = await client.post("/logs/clear/server")
        assert resp.status_code == 200
        assert (old / "server.out").read_text() == ""
        assert (new / "server.out").read_text() == ""


# Forwarding rules: provider validation only runs for enabled rules

class TestForwardingSaveValidation:

    @pytest.fixture()
    def validator(self, monkeypatch):
        import copycord.admin.app as app_mod
        mock = AsyncMock(
            return_value=(False, ["Telegram: invalid bot token. (Unauthorized)"], {})
        )
        monkeypatch.setattr(app_mod, "_validate_forwarding_provider_config", mock)
        yield mock
        db.delete_message_forward_rule("fwd-dead-token")

    def _payload(self, enabled):
        return {
            "rule_id": "fwd-dead-token",
            "guild_id": "123",
            "label": "tg",
            "provider": "telegram",
            "enabled": enabled,
            "config": {"bot_token": "dead", "chat_id": "1"},
        }

    @pytest.mark.asyncio
    async def test_disabling_skips_provider_validation(self, client, validator):
        resp = await client.post("/api/forwarding", json=self._payload(False))
        assert resp.status_code == 200
        assert resp.json()["ok"] is True
        validator.assert_not_awaited()
        rule = db.get_message_forwarding_rule("fwd-dead-token")
        assert rule is not None
        assert rule["enabled"] is False
        assert rule["config"]["bot_token"] == "dead"

    @pytest.mark.asyncio
    async def test_enabling_validates_and_returns_the_error_text(self, client, validator):
        resp = await client.post("/api/forwarding", json=self._payload(False))
        assert resp.status_code == 200
        resp = await client.post("/api/forwarding", json=self._payload(True))
        assert resp.status_code == 400
        assert resp.text == "Telegram: invalid bot token. (Unauthorized)"
        validator.assert_awaited_once()
        assert db.get_message_forwarding_rule("fwd-dead-token")["enabled"] is False


# Account guild list: cache, single-flight, rate limits (Discord is faked)

class _GuildsResp:
    """One scripted answer to GET /users/@me/guilds: a page (200) or an HTTP error."""

    def __init__(self, status, body, headers=None, delay=0.0):
        self.status = status
        self.body = body
        self.headers = headers or {}
        self.delay = delay


class _GuildsHTTP:
    """Stands in for HTTPClient: answers GET /users/@me/guilds from a queue of responses.

    One instance records every HTTPClient the code under test builds (token, proxy,
    max_retries) and every request, and counts close() calls.
    """

    def __init__(self, *responses):
        self.queue = list(responses)
        self.urls = []
        self.calls = []
        self.tokens = []
        self.proxies = []
        self.retries = []
        self.created = 0
        self.closed = 0

    def factory(self):
        outer = self

        class _Client:
            def __init__(self, token=None, *, proxy=None, max_retries=5, **kw):
                outer.created += 1
                outer.tokens.append(token)
                outer.proxies.append(proxy)
                outer.retries.append(max_retries)

            async def get(self, path, **kw):
                import asyncio
                from copycord.selfclient.errors import HTTPException, RateLimited

                params = kw.get("params") or {}
                outer.calls.append((path, dict(params)))
                outer.urls.append(
                    f"{path}?limit={params.get('limit')}&after={params.get('after')}"
                )
                resp = outer.queue.pop(0) if len(outer.queue) > 1 else outer.queue[0]
                if resp.delay:
                    await asyncio.sleep(resp.delay)
                if resp.status == 200:
                    return resp.body
                if resp.status == 429:
                    body = resp.body if isinstance(resp.body, dict) else {}
                    raise RateLimited(
                        float(body.get("retry_after") or resp.headers.get("Retry-After") or 1),
                        body,
                        method="GET",
                        path=path,
                    )
                raise HTTPException(resp.status, resp.body, method="GET", path=path)

            async def close(self):
                outer.closed += 1

        return _Client


def _guilds(*ids):
    return [{"id": str(i), "name": f"G{i}"} for i in ids]


@pytest.fixture()
def fake_discord(monkeypatch):
    import copycord.admin.app as app_mod

    app_mod._user_guilds_invalidate()
    app_mod._user_guilds_inflight.clear()
    app_mod._bot_guild_cache.clear()

    def install(*responses):
        fake = _GuildsHTTP(*responses)
        monkeypatch.setattr(app_mod, "HTTPClient", fake.factory())
        return fake

    yield install
    app_mod._user_guilds_invalidate()
    app_mod._user_guilds_inflight.clear()


class TestUserGuildsHelper:

    @pytest.mark.asyncio
    async def test_concurrent_callers_share_one_request(self, fake_discord):
        import asyncio
        import copycord.admin.app as app_mod

        sess = fake_discord(_GuildsResp(200, _guilds(1), delay=0.05))
        results = await asyncio.gather(*(app_mod._user_guilds("tok-a") for _ in range(6)))
        assert all(r == _guilds(1) for r in results)
        assert len(sess.urls) == 1
        assert sess.created == 1
        assert sess.closed == 1

    @pytest.mark.asyncio
    async def test_429_with_cache_serves_stale_until_reset(self, fake_discord):
        import copycord.admin.app as app_mod

        sess = fake_discord(_GuildsResp(200, _guilds(1)))
        await app_mod._user_guilds("tok-a")
        key = app_mod._token_key("tok-a")
        at, items = app_mod._user_guilds_cache[key]
        app_mod._user_guilds_cache[key] = (at - app_mod.USER_GUILDS_TTL - 1, items)

        sess.queue = [_GuildsResp(429, {"retry_after": 30, "global": False}, {"Retry-After": "30"})]
        assert await app_mod._user_guilds("tok-a") == _guilds(1)
        assert len(sess.urls) == 2
        # Still inside the reset window: stale list, Discord not called again.
        assert await app_mod._user_guilds("tok-a") == _guilds(1)
        assert await app_mod._user_guilds("tok-a", refresh=True) == _guilds(1)
        assert len(sess.urls) == 2

    @pytest.mark.asyncio
    async def test_429_without_cache_long_wait_raises(self, fake_discord):
        import copycord.admin.app as app_mod

        sess = fake_discord(_GuildsResp(429, {"retry_after": 5, "global": False}))
        with pytest.raises(app_mod.DiscordGuildsError) as err:
            await app_mod._user_guilds("tok-a")
        assert err.value.status == 429
        assert err.value.detail == "discord-rate-limited"
        # Blocked until the reset: no second request.
        with pytest.raises(app_mod.DiscordGuildsError):
            await app_mod._user_guilds("tok-a")
        assert len(sess.urls) == 1

    @pytest.mark.asyncio
    async def test_token_change_misses_cache(self, fake_discord):
        import copycord.admin.app as app_mod

        sess = fake_discord(_GuildsResp(200, _guilds(1)))
        await app_mod._user_guilds("tok-a")
        await app_mod._user_guilds("tok-b")
        assert len(sess.urls) == 2
        assert "tok-a" not in str(app_mod._user_guilds_cache)

    @pytest.mark.asyncio
    async def test_membership_pages_past_200(self, fake_discord):
        import copycord.admin.app as app_mod

        sess = fake_discord(
            _GuildsResp(200, _guilds(*range(1, 201))),
            _GuildsResp(200, _guilds(500)),
        )
        assert await app_mod._selfbot_in_guild("tok-a", 500) is True
        assert len(sess.urls) == 2
        assert sess.urls[1].endswith("after=200")
        assert [c[0] for c in sess.calls] == ["/users/@me/guilds"] * 2
        assert sess.calls[0][1] == {"limit": 200, "after": "0"}
        assert sess.calls[1][1] == {"limit": 200, "after": "200"}
        assert sess.retries == [1]
        # Served from the cache now.
        assert await app_mod._selfbot_in_guild("tok-a", 3) is True
        assert len(sess.urls) == 2

    @pytest.mark.asyncio
    async def test_client_guilds_route_reports_rate_limit(self, client, fake_discord):
        fake_discord(_GuildsResp(429, {"retry_after": 9, "global": False}))
        db.set_config("CLIENT_TOKEN", "tok-route")
        try:
            resp = await client.get("/api/client-guilds")
        finally:
            db.set_config("CLIENT_TOKEN", "")
        assert resp.status_code == 429
        assert resp.json() == {"detail": "discord-rate-limited"}
        assert int(resp.headers["Retry-After"]) >= 1


class TestUserGuildsErrorsAndProxy:
    """Error mapping and which proxy the guild list goes through (HTTPClient is faked)."""

    @pytest.mark.asyncio
    async def test_401_is_client_token_invalid(self, fake_discord):
        import copycord.admin.app as app_mod

        sess = fake_discord(_GuildsResp(401, {"message": "401: Unauthorized", "code": 0}))
        with pytest.raises(app_mod.DiscordGuildsError) as err:
            await app_mod._user_guilds("tok-a")
        assert err.value.detail == "client-token-invalid"
        assert sess.closed == 1

    @pytest.mark.asyncio
    async def test_other_http_error_is_fetch_failed(self, fake_discord):
        import copycord.admin.app as app_mod

        sess = fake_discord(_GuildsResp(500, {"message": "boom"}))
        with pytest.raises(app_mod.DiscordGuildsError) as err:
            await app_mod._user_guilds("tok-a")
        assert err.value.detail == "discord-guilds-fetch-failed"
        assert sess.closed == 1

    @pytest.mark.asyncio
    async def test_any_other_failure_is_fetch_failed_and_closes(self, fake_discord, monkeypatch):
        import copycord.admin.app as app_mod

        sess = fake_discord(_GuildsResp(200, []))

        async def boom(self, path, **kw):
            raise RuntimeError("curl_cffi is not installed")

        monkeypatch.setattr(app_mod.HTTPClient, "get", boom)
        with pytest.raises(app_mod.DiscordGuildsError) as err:
            await app_mod._user_guilds("tok-a")
        assert err.value.detail == "discord-guilds-fetch-failed"
        assert sess.closed == 1

    @pytest.mark.asyncio
    async def test_short_429_waits_once_then_succeeds(self, fake_discord, monkeypatch):
        import copycord.admin.app as app_mod

        slept = []

        async def fake_sleep(delay):
            slept.append(delay)

        monkeypatch.setattr(app_mod.asyncio, "sleep", fake_sleep)
        sess = fake_discord(
            _GuildsResp(429, {"retry_after": 1, "global": False}),
            _GuildsResp(200, _guilds(7)),
        )
        assert await app_mod._user_guilds("tok-a") == _guilds(7)
        assert slept == [1.0]
        assert len(sess.urls) == 2
        # One client for the whole lookup, closed once.
        assert sess.created == 1
        assert sess.closed == 1

    @pytest.mark.asyncio
    async def test_429_carries_retry_after(self, fake_discord):
        import copycord.admin.app as app_mod

        fake_discord(_GuildsResp(429, {"retry_after": 7, "global": False}))
        with pytest.raises(app_mod.DiscordGuildsError) as err:
            await app_mod._user_guilds("tok-a")
        assert err.value.status == 429
        assert err.value.retry_after == 7.0

    @pytest.mark.asyncio
    async def test_token_never_logged(self, fake_discord, caplog):
        import logging
        import copycord.admin.app as app_mod

        fake_discord(_GuildsResp(500, {"message": "boom"}))
        with caplog.at_level(logging.DEBUG):
            with pytest.raises(app_mod.DiscordGuildsError):
                await app_mod._user_guilds("tok-secret-value-1234567890")
        assert "tok-secret-value-1234567890" not in caplog.text

    @pytest.mark.asyncio
    async def test_client_token_uses_the_client_proxy(self, fake_discord, monkeypatch):
        import copycord.admin.app as app_mod

        monkeypatch.setattr(app_mod.db, "get_config", _config_of({"CLIENT_TOKEN": "tok-client"}))
        monkeypatch.setattr(app_mod, "_client_token_proxy", lambda t: "http://client.test:1")
        monkeypatch.setattr(app_mod, "_token_check_proxy", lambda t: "http://check.test:2")
        sess = fake_discord(_GuildsResp(200, _guilds(1)))
        assert await app_mod._selfbot_in_guild("tok-client", 1) is True
        assert sess.tokens == ["tok-client"]
        assert sess.proxies == ["http://client.test:1"]

    @pytest.mark.asyncio
    async def test_client_token_without_client_proxy_goes_direct(self, fake_discord, monkeypatch):
        import copycord.admin.app as app_mod

        monkeypatch.setattr(app_mod.db, "get_config", _config_of({"CLIENT_TOKEN": "tok-client"}))
        monkeypatch.setattr(app_mod, "_client_token_proxy", lambda t: None)
        sess = fake_discord(_GuildsResp(200, _guilds(1)))
        assert await app_mod._selfbot_in_guild("tok-client", 1) is True
        assert sess.proxies == [None]

    @pytest.mark.asyncio
    async def test_sending_token_keeps_the_proxy_its_caller_chose(self, fake_discord, monkeypatch):
        import copycord.admin.app as app_mod

        monkeypatch.setattr(app_mod.db, "get_config", _config_of({"CLIENT_TOKEN": "tok-client"}))

        def _boom(token):
            raise AssertionError("the client proxy is for the client token only")

        monkeypatch.setattr(app_mod, "_client_token_proxy", _boom)
        monkeypatch.setattr(app_mod, "_token_check_proxy", lambda t: "http://check.test:2")
        sess = fake_discord(_GuildsResp(200, _guilds(1)))
        proxy = app_mod._token_check_proxy("tok-send")
        assert await app_mod._selfbot_in_guild("tok-send", 1, proxy=proxy) is True
        assert sess.proxies == ["http://check.test:2"]

    @pytest.mark.asyncio
    async def test_sending_token_without_proxy_goes_direct(self, fake_discord, monkeypatch):
        import copycord.admin.app as app_mod

        monkeypatch.setattr(app_mod.db, "get_config", _config_of({"CLIENT_TOKEN": "tok-client"}))

        def _boom(token):
            raise AssertionError("the client proxy is for the client token only")

        monkeypatch.setattr(app_mod, "_client_token_proxy", _boom)
        sess = fake_discord(_GuildsResp(200, _guilds(1)))
        assert await app_mod._selfbot_in_guild("tok-send", 1) is True
        assert sess.proxies == [None]

    @pytest.mark.asyncio
    async def test_explicit_proxy_wins_for_the_client_token(self, fake_discord, monkeypatch):
        import copycord.admin.app as app_mod

        monkeypatch.setattr(app_mod.db, "get_config", _config_of({"CLIENT_TOKEN": "tok-client"}))
        monkeypatch.setattr(app_mod, "_client_token_proxy", lambda t: "http://client.test:1")
        sess = fake_discord(_GuildsResp(200, _guilds(1)))
        assert await app_mod._selfbot_in_guild("tok-client", 1, proxy="http://given.test:3") is True
        assert sess.proxies == ["http://given.test:3"]


def _config_of(values):
    """A db.get_config stand-in answering from a dict (default "" like the real one)."""

    def get_config(key, default=""):
        return values.get(key, default)

    return get_config


class _TokenCheckHTTP:
    """Stands in for HTTPClient in _check_client_token_valid: login() answers or raises."""

    def __init__(self, result):
        self.result = result
        self.built = []
        self.closed = 0

    def factory(self):
        outer = self

        class _Client:
            def __init__(self, token=None, *, proxy=None, max_retries=5, **kw):
                outer.built.append((token, proxy, max_retries))

            async def login(self):
                if isinstance(outer.result, BaseException):
                    raise outer.result
                return outer.result

            async def close(self):
                outer.closed += 1

        return _Client


class TestCheckClientTokenValid:

    def _install(self, monkeypatch, result, proxy="http://client.test:1"):
        import copycord.admin.app as app_mod

        fake = _TokenCheckHTTP(result)
        monkeypatch.setattr(app_mod, "HTTPClient", fake.factory())
        monkeypatch.setattr(app_mod, "_client_token_proxy", lambda t: proxy)
        return fake

    @pytest.mark.asyncio
    async def test_user_account_is_valid(self, monkeypatch):
        import copycord.admin.app as app_mod

        fake = self._install(monkeypatch, {"id": "1", "username": "u"})
        assert await app_mod._check_client_token_valid("  tok-user  ") is True
        assert fake.built == [("tok-user", "http://client.test:1", 1)]
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_no_proxy_when_the_client_role_has_none(self, monkeypatch):
        import copycord.admin.app as app_mod

        fake = self._install(monkeypatch, {"id": "1"}, proxy=None)
        assert await app_mod._check_client_token_valid("tok-user") is True
        assert fake.built == [("tok-user", None, 1)]

    @pytest.mark.asyncio
    async def test_bot_account_is_rejected(self, monkeypatch, caplog):
        import logging
        import copycord.admin.app as app_mod

        fake = self._install(monkeypatch, {"id": "1", "username": "b", "bot": True})
        with caplog.at_level(logging.WARNING):
            assert await app_mod._check_client_token_valid("tok-bot") is False
        assert "bot token" in caplog.text
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_non_dict_body_is_rejected(self, monkeypatch):
        import copycord.admin.app as app_mod

        fake = self._install(monkeypatch, None)
        assert await app_mod._check_client_token_valid("tok-user") is False
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_401_is_rejected(self, monkeypatch):
        import copycord.admin.app as app_mod
        from copycord.selfclient.errors import LoginFailure

        fake = self._install(monkeypatch, LoginFailure("Improper token has been passed."))
        assert await app_mod._check_client_token_valid("tok-user") is False
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_other_http_errors_and_rate_limits_are_rejected(self, monkeypatch):
        import copycord.admin.app as app_mod
        from copycord.selfclient.errors import HTTPException, RateLimited

        for exc in (
            HTTPException(500, {"message": "boom"}, method="GET", path="/users/@me"),
            HTTPException(0, None, method="GET", path="/users/@me", body="timeout"),
            RateLimited(3, {"retry_after": 3}, method="GET", path="/users/@me"),
        ):
            fake = self._install(monkeypatch, exc)
            assert await app_mod._check_client_token_valid("tok-user") is False
            assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_exception_is_rejected_and_never_logs_the_token(self, monkeypatch, caplog):
        import logging
        import copycord.admin.app as app_mod

        fake = self._install(monkeypatch, RuntimeError("curl_cffi is not installed"))
        with caplog.at_level(logging.DEBUG):
            assert await app_mod._check_client_token_valid("tok-secret-value-1234567890") is False
        assert fake.closed == 1
        assert "tok-secret-value-1234567890" not in caplog.text

    @pytest.mark.asyncio
    async def test_empty_token_makes_no_request(self, monkeypatch):
        import copycord.admin.app as app_mod

        fake = self._install(monkeypatch, {"id": "1"})
        assert await app_mod._check_client_token_valid("   ") is False
        assert fake.built == []


@pytest.fixture()
def client_proxy_cfg(monkeypatch):
    """Drive _client_token_proxy: enabled flag, favorites and proxies.txt contents."""
    import json
    import copycord.admin.app as app_mod

    values = {}
    monkeypatch.setattr(app_mod.db, "get_config", _config_of(values))
    proxies = []
    monkeypatch.setattr(app_mod, "_user_token_proxies", lambda: list(proxies))

    def setup(*, enabled=None, favorites=None, available=()):
        values.clear()
        if enabled is not None:
            values["ENABLE_CLIENT_PROXIES"] = enabled
        if favorites is not None:
            values["CLIENT_FAVORITE_PROXIES"] = json.dumps(favorites)
        proxies[:] = list(available)

    return setup


class TestClientTokenProxy:

    POOL = ["http://p1.test:1", "http://p2.test:2", "http://p3.test:3"]

    def test_disabled_is_none_even_with_proxies_and_favorites(self, client_proxy_cfg):
        import copycord.admin.app as app_mod

        for flag in (None, "", "false", "0", "no"):
            client_proxy_cfg(enabled=flag, favorites=[self.POOL[1]], available=self.POOL)
            assert app_mod._client_token_proxy("tok-client") is None

    def test_enabled_with_no_proxies_is_none(self, client_proxy_cfg):
        import copycord.admin.app as app_mod

        client_proxy_cfg(enabled="true", favorites=[self.POOL[1]], available=[])
        assert app_mod._client_token_proxy("tok-client") is None

    @pytest.mark.parametrize("flag", ["true", "TRUE", " 1 ", "yes"])
    def test_enabled_flag_parsing(self, client_proxy_cfg, flag):
        import copycord.admin.app as app_mod

        client_proxy_cfg(enabled=flag, favorites=[self.POOL[2]], available=self.POOL)
        assert app_mod._client_token_proxy("tok-client") == self.POOL[2]

    def test_first_starred_proxy_wins(self, client_proxy_cfg):
        import copycord.admin.app as app_mod

        client_proxy_cfg(
            enabled="true", favorites=[self.POOL[2], self.POOL[0]], available=self.POOL
        )
        assert app_mod._client_token_proxy("tok-client") == self.POOL[2]

    def test_favorite_written_as_a_raw_line_matches_the_normalised_proxy(self, client_proxy_cfg):
        import copycord.admin.app as app_mod

        client_proxy_cfg(enabled="true", favorites=["p2.test:2"], available=self.POOL)
        assert app_mod._client_token_proxy("tok-client") == self.POOL[1]

    def test_without_favorites_uses_the_stable_hash_pick(self, client_proxy_cfg):
        import copycord.admin.app as app_mod

        client_proxy_cfg(enabled="true", available=self.POOL)
        picks = {app_mod._client_token_proxy("tok-client") for _ in range(5)}
        assert picks == {app_mod._token_check_proxy("tok-client")}
        assert picks.pop() in self.POOL

    def test_favorite_missing_from_proxies_txt_is_ignored(self, client_proxy_cfg):
        import copycord.admin.app as app_mod

        client_proxy_cfg(enabled="true", favorites=["http://gone.test:9"], available=self.POOL)
        assert app_mod._client_token_proxy("tok-client") == app_mod._token_check_proxy("tok-client")

    def test_first_available_favorite_skips_missing_ones(self, client_proxy_cfg):
        import copycord.admin.app as app_mod

        client_proxy_cfg(
            enabled="true", favorites=["http://gone.test:9", self.POOL[1]], available=self.POOL
        )
        assert app_mod._client_token_proxy("tok-client") == self.POOL[1]

    def test_malformed_favorites_fall_back_to_the_hash_pick(self, client_proxy_cfg, monkeypatch):
        import copycord.admin.app as app_mod

        client_proxy_cfg(available=self.POOL)
        monkeypatch.setattr(
            app_mod.db,
            "get_config",
            _config_of({"ENABLE_CLIENT_PROXIES": "true", "CLIENT_FAVORITE_PROXIES": "not json"}),
        )
        assert app_mod._client_token_proxy("tok-client") == app_mod._token_check_proxy("tok-client")


class _PathHTTP:
    """Stands in for HTTPClient: answers each GET path from a dict (value, or exception to raise).

    Records every client built (token, proxy, max_retries), every request and close() calls.
    """

    def __init__(self, answers):
        self.answers = answers
        self.built = []
        self.calls = []
        self.closed = 0

    def factory(self):
        outer = self

        class _Client:
            def __init__(self, token=None, *, proxy=None, max_retries=5, **kw):
                outer.built.append((token, proxy, max_retries))

            async def get(self, path, **kw):
                outer.calls.append((path, dict(kw.get("params") or {})))
                ans = outer.answers[path]
                if isinstance(ans, BaseException):
                    raise ans
                return ans

            async def login(self):
                return await self.get("/users/@me")

            async def close(self):
                outer.closed += 1

        return _Client


def _self_http_error(status, body=None, path="/x"):
    from copycord.selfclient.errors import HTTPException

    return HTTPException(status, body, method="GET", path=path)


def _undecodable_error(path="/x"):
    """What HTTPClient raises for a 200 whose body is not JSON (no chained cause)."""
    from copycord.selfclient.errors import HTTPException

    return HTTPException(0, None, method="GET", path=path, body="<html>nope</html>")


def _transport_error(path="/x"):
    """What HTTPClient raises when the request itself failed (cause chained)."""
    from copycord.selfclient.errors import HTTPException

    try:
        try:
            raise OSError("connection reset")
        except OSError as inner:
            raise HTTPException(0, None, method="GET", path=path, body=repr(inner)) from inner
    except HTTPException as e:
        return e


class TestMappingGuildReadsThroughHTTPClient:
    """channels, active threads and roles of the mapping's source guild, as the client role."""

    ORIG = 111
    CHANNELS = f"/guilds/{ORIG}/channels"
    THREADS = f"/guilds/{ORIG}/threads/active"
    ROLES = f"/guilds/{ORIG}/roles"

    def _mapping(self):
        return db.upsert_guild_mapping(
            mapping_id=None,
            mapping_name="Reads",
            original_guild_id=self.ORIG,
            original_guild_name="",
            original_guild_icon_url=None,
            cloned_guild_id=222,
            cloned_guild_name="",
            settings=None,
        )

    def _install(self, monkeypatch, answers, token="tok-client", proxy="http://client.test:1"):
        import copycord.admin.app as app_mod

        fake = _PathHTTP(answers)
        monkeypatch.setattr(app_mod, "HTTPClient", fake.factory())
        monkeypatch.setattr(app_mod, "_client_token_proxy", lambda t: proxy)
        monkeypatch.setattr(app_mod.db, "get_all_config", lambda: {"CLIENT_TOKEN": token})
        return fake

    # channels

    @pytest.mark.asyncio
    async def test_channels_success_contract_and_threads(self, client, monkeypatch):
        fake = self._install(
            monkeypatch,
            {
                self.CHANNELS: [
                    {"id": 10, "name": "Cat", "type": 4, "position": 1},
                    {"id": 11, "name": "general", "type": 0, "position": 2, "parent_id": 10},
                ],
                self.THREADS: {
                    "threads": [{"id": 12, "name": "t", "type": 11, "parent_id": 11}]
                },
            },
        )
        resp = await client.get(f"/api/mappings/{self._mapping()}/channels")
        assert resp.status_code == 200
        body = resp.json()
        assert body["ok"] is True
        assert body["categories"] == [
            {"id": "10", "name": "Cat", "type": 4, "position": 1, "parent_id": None}
        ]
        assert body["channels"][0] == {
            "id": "11", "name": "general", "type": 0, "position": 2, "parent_id": "10",
        }
        assert body["channels"][1]["id"] == "12"
        assert body["channels"][1]["is_thread"] is True
        assert body["channels"][1]["parent_name"] == "general"
        assert [c[0] for c in fake.calls] == [self.CHANNELS, self.THREADS]
        # Both calls: client token, client proxy, one attempt, client closed each time.
        assert fake.built == [("tok-client", "http://client.test:1", 1)] * 2
        assert fake.closed == 2

    @pytest.mark.asyncio
    async def test_channels_without_a_client_proxy_go_direct(self, client, monkeypatch):
        fake = self._install(
            monkeypatch, {self.CHANNELS: [], self.THREADS: {"threads": []}}, proxy=None
        )
        resp = await client.get(f"/api/mappings/{self._mapping()}/channels")
        assert resp.status_code == 200
        assert [b[1] for b in fake.built] == [None, None]

    @pytest.mark.asyncio
    async def test_channels_missing_token_is_400_and_makes_no_request(self, client, monkeypatch):
        fake = self._install(monkeypatch, {}, token="  ")
        resp = await client.get(f"/api/mappings/{self._mapping()}/channels")
        assert resp.status_code == 400
        assert resp.json()["detail"] == "client-token-missing"
        assert fake.built == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [401, 403, 404, 429, 500])
    async def test_channels_non_200_is_502_fetch_failed(self, client, monkeypatch, status):
        fake = self._install(
            monkeypatch,
            {self.CHANNELS: _self_http_error(status, {"message": "nope"}, self.CHANNELS)},
        )
        resp = await client.get(f"/api/mappings/{self._mapping()}/channels")
        assert resp.status_code == 502
        assert resp.json()["detail"] == "discord-channels-fetch-failed"
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_channels_non_json_answer_is_502_json_error(self, client, monkeypatch):
        fake = self._install(monkeypatch, {self.CHANNELS: _undecodable_error(self.CHANNELS)})
        resp = await client.get(f"/api/mappings/{self._mapping()}/channels")
        assert resp.status_code == 502
        assert resp.json()["detail"] == "discord-channels-json-error"
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_channels_transport_failure_is_502_error(self, client, monkeypatch):
        fake = self._install(monkeypatch, {self.CHANNELS: _transport_error(self.CHANNELS)})
        resp = await client.get(f"/api/mappings/{self._mapping()}/channels")
        assert resp.status_code == 502
        assert resp.json()["detail"] == "discord-channels-error"
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_roles_transport_failure_is_502_error(self, client, monkeypatch):
        fake = self._install(monkeypatch, {self.ROLES: _transport_error(self.ROLES)})
        resp = await client.get(f"/api/mappings/{self._mapping()}/roles")
        assert resp.status_code == 502
        assert resp.json()["detail"] == "discord-roles-error"
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_channels_unexpected_exception_is_502_error(self, client, monkeypatch):
        fake = self._install(monkeypatch, {self.CHANNELS: RuntimeError("curl_cffi is not installed")})
        resp = await client.get(f"/api/mappings/{self._mapping()}/channels")
        assert resp.status_code == 502
        assert resp.json()["detail"] == "discord-channels-error"
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_channels_failure_logs_no_token(self, client, monkeypatch, caplog):
        import logging

        self._install(
            monkeypatch,
            {self.CHANNELS: _self_http_error(500, {"message": "boom"}, self.CHANNELS)},
            token="tok-secret-value-1234567890",
        )
        with caplog.at_level(logging.DEBUG):
            await client.get(f"/api/mappings/{self._mapping()}/channels")
        assert "tok-secret-value-1234567890" not in caplog.text

    # active threads (best effort)

    @pytest.mark.asyncio
    async def test_active_threads_success_and_client(self, monkeypatch):
        import copycord.admin.app as app_mod

        fake = self._install(
            monkeypatch,
            {
                self.THREADS: {
                    "threads": [
                        {"id": 5, "name": "a", "type": 11, "parent_id": 9},
                        {"name": "no id"},
                        {"id": 6, "type": 12},
                    ]
                }
            },
        )
        out = await app_mod._fetch_active_threads(self.ORIG, "tok-client")
        assert out == [
            {"id": "5", "name": "a", "type": 11, "position": 0, "parent_id": "9", "is_thread": True},
            {"id": "6", "name": "ID 6", "type": 12, "position": 0, "parent_id": None, "is_thread": True},
        ]
        assert fake.calls == [(self.THREADS, {})]
        assert fake.built == [("tok-client", "http://client.test:1", 1)]
        assert fake.closed == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "failure",
        [
            _self_http_error(403, {"message": "Missing Access"}),
            _self_http_error(429, {"retry_after": 2}),
            _undecodable_error(),
            _transport_error(),
            RuntimeError("curl_cffi is not installed"),
        ],
    )
    async def test_active_threads_swallow_every_failure(self, monkeypatch, failure):
        import copycord.admin.app as app_mod

        fake = self._install(monkeypatch, {self.THREADS: failure})
        assert await app_mod._fetch_active_threads(self.ORIG, "tok-client") == []
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_active_threads_null_payload_is_empty(self, monkeypatch):
        import copycord.admin.app as app_mod

        self._install(monkeypatch, {self.THREADS: None})
        assert await app_mod._fetch_active_threads(self.ORIG, "tok-client") == []

    @pytest.mark.asyncio
    async def test_channels_still_answer_when_threads_fail(self, client, monkeypatch):
        self._install(
            monkeypatch,
            {
                self.CHANNELS: [{"id": 11, "name": "general", "type": 0}],
                self.THREADS: _self_http_error(500, {"message": "boom"}),
            },
        )
        resp = await client.get(f"/api/mappings/{self._mapping()}/channels")
        assert resp.status_code == 200
        assert [c["id"] for c in resp.json()["channels"]] == ["11"]

    # roles

    @pytest.mark.asyncio
    async def test_roles_success_contract(self, client, monkeypatch):
        fake = self._install(
            monkeypatch,
            {
                self.ROLES: [
                    {"id": str(self.ORIG), "name": "@everyone", "position": 0},
                    {"id": "31", "name": "Mod", "position": 3, "color": 5},
                    {"id": "32", "name": "Member", "position": 1},
                ]
            },
        )
        resp = await client.get(f"/api/mappings/{self._mapping()}/roles")
        assert resp.status_code == 200
        body = resp.json()
        assert body["ok"] is True
        assert [r["id"] for r in body["roles"]] == ["31", "32"]
        assert fake.calls == [(self.ROLES, {})]
        assert fake.built == [("tok-client", "http://client.test:1", 1)]
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_roles_missing_token_is_400_and_makes_no_request(self, client, monkeypatch):
        fake = self._install(monkeypatch, {}, token="")
        resp = await client.get(f"/api/mappings/{self._mapping()}/roles")
        assert resp.status_code == 400
        assert resp.json()["detail"] == "client-token-missing"
        assert fake.built == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", [401, 403, 429, 500])
    async def test_roles_non_200_is_502_fetch_failed(self, client, monkeypatch, status):
        fake = self._install(
            monkeypatch,
            {self.ROLES: _self_http_error(status, {"message": "nope"}, self.ROLES)},
        )
        resp = await client.get(f"/api/mappings/{self._mapping()}/roles")
        assert resp.status_code == 502
        assert resp.json()["detail"] == "discord-roles-fetch-failed"
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_roles_non_json_answer_is_502_json_error(self, client, monkeypatch):
        fake = self._install(monkeypatch, {self.ROLES: _undecodable_error(self.ROLES)})
        resp = await client.get(f"/api/mappings/{self._mapping()}/roles")
        assert resp.status_code == 502
        assert resp.json()["detail"] == "discord-roles-json-error"
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_roles_unexpected_exception_is_502_error(self, client, monkeypatch):
        fake = self._install(monkeypatch, {self.ROLES: RuntimeError("boom")})
        resp = await client.get(f"/api/mappings/{self._mapping()}/roles")
        assert resp.status_code == 502
        assert resp.json()["detail"] == "discord-roles-error"
        assert fake.closed == 1


class TestSelfbotIdentity:
    """The sending-token identity lookup goes through HTTPClient behind the given proxy."""

    def _install(self, monkeypatch, answer):
        import copycord.admin.app as app_mod

        fake = _PathHTTP({"/users/@me": answer})
        monkeypatch.setattr(app_mod, "HTTPClient", fake.factory())

        def _boom(token):
            raise AssertionError("the identity lookup keeps the proxy its caller chose")

        monkeypatch.setattr(app_mod, "_client_token_proxy", _boom)
        return fake

    @pytest.mark.asyncio
    async def test_success_contract(self, monkeypatch):
        import copycord.admin.app as app_mod

        fake = self._install(
            monkeypatch,
            {"id": 42, "username": "tester", "discriminator": "0", "global_name": "Tess", "avatar": None},
        )
        ident = await app_mod._selfbot_identity("tok-send", proxy="http://send.test:5")
        assert ident == {
            "id": "42",
            "username": "tester",
            "global_name": "Tess",
            "avatar_url": app_mod._user_avatar_url("42", None),
        }
        assert fake.built == [("tok-send", "http://send.test:5", 1)]
        assert fake.calls == [("/users/@me", {})]
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_legacy_discriminator_is_appended(self, monkeypatch):
        import copycord.admin.app as app_mod

        self._install(monkeypatch, {"id": "7", "username": "old", "discriminator": "1234"})
        ident = await app_mod._selfbot_identity("tok-send")
        assert ident["username"] == "old#1234"
        assert ident["global_name"] is None

    @pytest.mark.asyncio
    async def test_no_proxy_goes_direct(self, monkeypatch):
        import copycord.admin.app as app_mod

        fake = self._install(monkeypatch, {"id": "7", "username": "u"})
        assert (await app_mod._selfbot_identity("tok-send"))["id"] == "7"
        assert fake.built == [("tok-send", None, 1)]

    @pytest.mark.asyncio
    async def test_empty_token_makes_no_request(self, monkeypatch):
        import copycord.admin.app as app_mod

        fake = self._install(monkeypatch, {"id": "7"})
        assert await app_mod._selfbot_identity("") is None
        assert fake.built == []

    @pytest.mark.asyncio
    async def test_body_without_an_id_is_invalid(self, monkeypatch):
        import copycord.admin.app as app_mod

        fake = self._install(monkeypatch, {"username": "u"})
        assert await app_mod._selfbot_identity("tok-send") is None
        assert fake.closed == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "failure",
        [
            _self_http_error(401, {"message": "401: Unauthorized"}, "/users/@me"),
            _self_http_error(403, {"message": "locked"}, "/users/@me"),
            _self_http_error(429, {"retry_after": 2}, "/users/@me"),
            _undecodable_error("/users/@me"),
            _transport_error("/users/@me"),
            RuntimeError("curl_cffi is not installed"),
            None,
        ],
    )
    async def test_every_failure_is_none_and_closes(self, monkeypatch, failure):
        import copycord.admin.app as app_mod

        fake = self._install(monkeypatch, failure)
        assert await app_mod._selfbot_identity("tok-send", proxy="http://send.test:5") is None
        assert fake.closed == 1

    @pytest.mark.asyncio
    async def test_failure_never_logs_the_token(self, monkeypatch, caplog):
        import logging
        import copycord.admin.app as app_mod

        self._install(monkeypatch, RuntimeError("boom"))
        with caplog.at_level(logging.DEBUG):
            assert await app_mod._selfbot_identity("tok-secret-value-1234567890") is None
        assert "tok-secret-value-1234567890" not in caplog.text


# Mapping save: membership checks

class TestMappingSaveChecks:

    def _make_mapping(self):
        return db.upsert_guild_mapping(
            mapping_id=None,
            mapping_name="Save checks",
            original_guild_id=111,
            original_guild_name="",
            original_guild_icon_url=None,
            cloned_guild_id=222,
            cloned_guild_name="",
        )

    def _concurrent_checks(self, monkeypatch):
        import asyncio
        import copycord.admin.app as app_mod

        state = {"active": 0, "peak": 0, "calls": []}

        def fake(name):
            async def check(token, gid):
                state["calls"].append((name, gid))
                state["active"] += 1
                state["peak"] = max(state["peak"], state["active"])
                await asyncio.sleep(0.05)
                state["active"] -= 1
                return True

            return check

        monkeypatch.setattr(app_mod, "_selfbot_in_guild", fake("host"))
        monkeypatch.setattr(app_mod, "_bot_in_guild", fake("clone"))
        return state

    @pytest.mark.asyncio
    async def test_patch_same_ids_skips_checks(self, client, monkeypatch):
        import copycord.admin.app as app_mod

        host = AsyncMock(return_value=False)
        bot = AsyncMock(return_value=False)
        monkeypatch.setattr(app_mod, "_selfbot_in_guild", host)
        monkeypatch.setattr(app_mod, "_bot_in_guild", bot)
        mid = self._make_mapping()
        resp = await client.patch(
            f"/api/guild-mappings/{mid}",
            json={"mapping_name": "Renamed", "original_guild_id": "111", "cloned_guild_id": "222"},
        )
        assert resp.status_code == 200
        host.assert_not_awaited()
        bot.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_patch_changed_ids_checks_both_concurrently(self, client, monkeypatch):
        state = self._concurrent_checks(monkeypatch)
        mid = self._make_mapping()
        resp = await client.patch(
            f"/api/guild-mappings/{mid}",
            json={"mapping_name": "Moved", "original_guild_id": "333", "cloned_guild_id": "222"},
        )
        assert resp.status_code == 200
        assert sorted(state["calls"]) == [("clone", 222), ("host", 333)]
        assert state["peak"] == 2

    @pytest.mark.asyncio
    async def test_patch_changed_ids_still_rejects_non_member(self, client, monkeypatch):
        import copycord.admin.app as app_mod

        monkeypatch.setattr(app_mod, "_selfbot_in_guild", AsyncMock(return_value=False))
        monkeypatch.setattr(app_mod, "_bot_in_guild", AsyncMock(return_value=True))
        mid = self._make_mapping()
        resp = await client.patch(
            f"/api/guild-mappings/{mid}",
            json={"mapping_name": "Moved", "original_guild_id": "333", "cloned_guild_id": "222"},
        )
        assert resp.status_code == 400
        assert resp.json()["which"] == "original_guild_id"


# Warm token pool glue

class TestTokenPoolGlue:

    def test_enrich_from_bus_copies_token_pool(self):
        import copycord.admin.app as app_mod

        pool = {"keep_online": 5, "live": 1, "max_loop_lag_ms": 2.5, "tokens": {}}
        out = app_mod._enrich_from_bus(
            {"status": "running"}, {"pid": 7, "running": True, "token_pool": pool}
        )
        assert out["token_pool"] == pool
        assert out["status"] == "running"
        assert out["pid"] == 7
        assert out["running"] is True

    def test_enrich_from_bus_token_pool_null_or_absent(self):
        import copycord.admin.app as app_mod

        assert app_mod._enrich_from_bus({}, {"token_pool": None})["token_pool"] is None
        assert app_mod._enrich_from_bus({}, {"token_pool": "junk"})["token_pool"] is None
        assert "token_pool" not in app_mod._enrich_from_bus({}, {"status": "x"})

    def _make_mapping(self):
        return db.upsert_guild_mapping(
            mapping_id=None,
            mapping_name="Pool glue",
            original_guild_id=111,
            original_guild_name="",
            original_guild_icon_url=None,
            cloned_guild_id=222,
            cloned_guild_name="",
        )

    def _reloads(self, mock):
        return [
            c for c in mock.call_args_list
            if len(c.args) > 1 and c.args[1] == {"type": "reload_user_tokens"}
        ]

    @pytest.mark.asyncio
    async def test_token_changes_and_settings_save_reload_pool(self, client, monkeypatch):
        import copycord.admin.app as app_mod

        ws = AsyncMock(return_value={"ok": True})
        monkeypatch.setattr(app_mod, "_ws_cmd", ws)
        monkeypatch.setattr(app_mod, "_selfbot_in_guild", AsyncMock(return_value=True))
        monkeypatch.setattr(app_mod, "_bot_in_guild", AsyncMock(return_value=True))
        monkeypatch.setattr(app_mod, "_selfbot_identity", AsyncMock(return_value=None))
        mid = self._make_mapping()

        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens", json={"token": "tokaaaaaaaa"}
        )
        tid = resp.json()["token"]["id"]
        assert len(self._reloads(ws)) == 1

        await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/bulk",
            json={"tokens": "tokbbbbbbbb\ntokcccccccc"},
        )
        assert len(self._reloads(ws)) == 2

        await client.patch(
            f"/api/guild-mappings/{mid}/user-tokens/{tid}", json={"enabled": False}
        )
        assert len(self._reloads(ws)) == 3

        await client.delete(f"/api/guild-mappings/{mid}/user-tokens/{tid}")
        assert len(self._reloads(ws)) == 4

        ids = [t["id"] for t in (await client.get(f"/api/guild-mappings/{mid}/user-tokens")).json()["tokens"]]
        await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/delete", json={"ids": ids[:1]}
        )
        assert len(self._reloads(ws)) == 5

        await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/delete", json={"scope": "all"}
        )
        assert len(self._reloads(ws)) == 6

        resp = await client.patch(
            f"/api/guild-mappings/{mid}",
            json={
                "mapping_name": "Pool glue",
                "original_guild_id": "111",
                "cloned_guild_id": "222",
                "settings": {"USER_TOKEN_PRESENCE": "busy", "USER_TOKEN_PRESENCE_ROTATE": True},
            },
        )
        assert resp.status_code == 200
        assert len(self._reloads(ws)) == 7
        assert all(c.args[0] == app_mod.SERVER_AGENT_URL for c in self._reloads(ws))

    @pytest.mark.asyncio
    async def test_reload_send_failure_only_logs(self, client, monkeypatch):
        import copycord.admin.app as app_mod

        from unittest.mock import Mock

        monkeypatch.setattr(app_mod, "_ws_cmd", Mock(side_effect=RuntimeError("down")))
        monkeypatch.setattr(app_mod, "_selfbot_in_guild", AsyncMock(return_value=True))
        monkeypatch.setattr(app_mod, "_selfbot_identity", AsyncMock(return_value=None))
        mid = self._make_mapping()
        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens", json={"token": "tokdddddddd"}
        )
        assert resp.status_code == 200
        assert resp.json()["ok"] is True


# Mappings that send through proxies need proxies for token checks

PROXIES_REQUIRED = (
    "No proxies are configured. Add proxies, or turn off Send through proxies for this mapping."
)


class TestProxiesRequired:

    def _mapping(self, settings=None):
        # Send through proxies on unless the test says otherwise (the default is off).
        return db.upsert_guild_mapping(
            mapping_id=None,
            mapping_name="Proxy rule",
            original_guild_id=111,
            original_guild_name="",
            original_guild_icon_url=None,
            cloned_guild_id=222,
            cloned_guild_name="",
            settings={"USER_TOKEN_USE_PROXIES": True, **(settings or {})},
        )

    def _discord(self, monkeypatch, *, proxies=()):
        import copycord.admin.app as app_mod

        monkeypatch.setattr(app_mod, "_user_token_proxies", lambda: list(proxies))
        mocks = {
            "_selfbot_in_guild": AsyncMock(return_value=True),
            "_selfbot_identity": AsyncMock(return_value=None),
            "_bot_in_guild": AsyncMock(return_value=True),
        }
        for name, mock in mocks.items():
            monkeypatch.setattr(app_mod, name, mock)
        return mocks

    def _assert_refused(self, resp, mocks):
        assert resp.status_code == 400
        assert resp.json() == {"ok": False, "error": PROXIES_REQUIRED}
        for mock in mocks.values():
            mock.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_add_without_proxies_is_refused_with_no_discord_call(self, client, monkeypatch):
        mocks = self._discord(monkeypatch)
        mid = self._mapping()
        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens", json={"token": "tokaaaaaaaa"}
        )
        self._assert_refused(resp, mocks)
        assert db.list_mapping_tokens(mid) == []

    @pytest.mark.asyncio
    async def test_bulk_add_without_proxies_is_refused(self, client, monkeypatch):
        mocks = self._discord(monkeypatch)
        mid = self._mapping()
        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/bulk",
            json={"tokens": "tokaaaaaaaa\ntokbbbbbbbb"},
        )
        self._assert_refused(resp, mocks)
        assert db.list_mapping_tokens(mid) == []

    @pytest.mark.asyncio
    async def test_verify_without_proxies_is_refused(self, client, monkeypatch):
        mocks = self._discord(monkeypatch)
        mid = self._mapping()
        db.add_mapping_token(mid, "tokaaaaaaaa")
        resp = await client.post(f"/api/guild-mappings/{mid}/user-tokens/verify")
        self._assert_refused(resp, mocks)

    @pytest.mark.asyncio
    async def test_reenabling_a_token_without_proxies_is_refused(self, client, monkeypatch):
        self._discord(monkeypatch)
        mid = self._mapping()
        tid = db.add_mapping_token(mid, "tokaaaaaaaa")
        db.set_mapping_token_enabled(tid, False)
        resp = await client.patch(
            f"/api/guild-mappings/{mid}/user-tokens/{tid}", json={"enabled": True}
        )
        assert resp.status_code == 400
        assert resp.json()["error"] == PROXIES_REQUIRED
        # Turning one off is always allowed.
        db.set_mapping_token_enabled(tid, True)
        resp = await client.patch(
            f"/api/guild-mappings/{mid}/user-tokens/{tid}", json={"enabled": False}
        )
        assert resp.status_code == 200

    @pytest.mark.asyncio
    async def test_add_with_proxies_checks_through_a_proxy(self, client, monkeypatch):
        mocks = self._discord(monkeypatch, proxies=["http://p1.test:1", "http://p2.test:2"])
        mid = self._mapping()
        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens", json={"token": "tokaaaaaaaa"}
        )
        assert resp.status_code == 200
        proxy = mocks["_selfbot_in_guild"].await_args.kwargs["proxy"]
        assert proxy in ("http://p1.test:1", "http://p2.test:2")
        assert mocks["_selfbot_identity"].await_args.kwargs["proxy"] == proxy

    def _patch(self, client, mid, settings):
        return client.patch(
            f"/api/guild-mappings/{mid}",
            json={
                "mapping_name": "Proxy rule",
                "original_guild_id": "111",
                "cloned_guild_id": "222",
                "settings": {"USER_TOKEN_USE_PROXIES": True, **settings},
            },
        )

    @pytest.mark.asyncio
    async def test_unset_mapping_adds_a_token_directly_without_proxies(self, client, monkeypatch):
        mocks = self._discord(monkeypatch)
        mid = db.upsert_guild_mapping(
            mapping_id=None,
            mapping_name="Direct",
            original_guild_id=111,
            original_guild_name="",
            original_guild_icon_url=None,
            cloned_guild_id=222,
            cloned_guild_name="",
            settings={},
        )
        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens", json={"token": "tokaaaaaaaa"}
        )
        assert resp.status_code == 200
        assert mocks["_selfbot_in_guild"].await_args.kwargs["proxy"] is None

    @pytest.mark.asyncio
    async def test_turning_user_tokens_on_without_proxies_is_refused(self, client, monkeypatch):
        self._discord(monkeypatch)
        mid = self._mapping({"USE_USER_TOKENS": False})
        db.add_mapping_token(mid, "tokaaaaaaaa")
        resp = await self._patch(client, mid, {"USE_USER_TOKENS": True})
        assert resp.status_code == 400
        assert resp.json() == {"ok": False, "error": PROXIES_REQUIRED}
        assert db.get_mapping_by_id(mid)["settings"].get("USE_USER_TOKENS") is False

    @pytest.mark.asyncio
    async def test_unrelated_save_with_tokens_on_is_kept_with_a_warning(self, client, monkeypatch):
        self._discord(monkeypatch)
        mid = self._mapping({"USE_USER_TOKENS": True})
        db.add_mapping_token(mid, "tokaaaaaaaa")
        resp = await self._patch(
            client, mid, {"USE_USER_TOKENS": True, "USER_TOKEN_TYPING": True}
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["ok"] is True
        assert body["proxy_warning"] == PROXIES_REQUIRED
        assert db.get_mapping_by_id(mid)["settings"]["USER_TOKEN_TYPING"] is True

    @pytest.mark.asyncio
    async def test_turning_on_with_no_tokens_or_with_proxies_is_accepted(self, client, monkeypatch):
        self._discord(monkeypatch)
        mid = self._mapping({"USE_USER_TOKENS": False})
        resp = await self._patch(client, mid, {"USE_USER_TOKENS": True})
        assert resp.status_code == 200
        assert "proxy_warning" not in resp.json()

        db.delete_guild_mapping(mid)
        mid2 = self._mapping({"USE_USER_TOKENS": False})
        db.add_mapping_token(mid2, "tokbbbbbbbb")
        self._discord(monkeypatch, proxies=["http://p1.test:1"])
        resp = await self._patch(client, mid2, {"USE_USER_TOKENS": True})
        assert resp.status_code == 200
        assert "proxy_warning" not in resp.json()

    def test_check_proxy_is_stable_per_token(self, monkeypatch):
        import copycord.admin.app as app_mod

        monkeypatch.setattr(app_mod, "_user_token_proxies", lambda: ["http://a:1", "http://b:2"])
        picks = {app_mod._token_check_proxy("tokaaaaaaaa") for _ in range(5)}
        assert len(picks) == 1
        monkeypatch.setattr(app_mod, "_user_token_proxies", lambda: [])
        assert app_mod._token_check_proxy("tokaaaaaaaa") is None


class TestParallelTokenChecks:
    """Verify and bulk add check tokens in parallel across proxies, one at a time per proxy."""

    def _mapping(self, settings=None):
        return db.upsert_guild_mapping(
            mapping_id=None,
            mapping_name="Parallel",
            original_guild_id=111,
            original_guild_name="",
            original_guild_icon_url=None,
            cloned_guild_id=222,
            cloned_guild_name="",
            # Send through proxies on unless the test says otherwise (the default is off).
            settings={"USER_TOKEN_USE_PROXIES": True, **(settings or {})},
        )

    def _no_proxy_lookups(self, monkeypatch):
        """Make any proxy lookup fail the test, for the direct check path."""
        import copycord.admin.app as app_mod

        def _boom(*a, **k):
            raise AssertionError("proxy lookup on the direct path")

        monkeypatch.setattr(app_mod, "_user_token_proxies", _boom)
        monkeypatch.setattr(app_mod, "_token_check_proxy", _boom)
        monkeypatch.setattr(app_mod, "_selfbot_identity", AsyncMock(return_value=None))

    def _proxies(self, monkeypatch, proxy_of):
        """Pin each token to a proxy; proxy_of maps token -> proxy url."""
        import copycord.admin.app as app_mod

        monkeypatch.setattr(
            app_mod, "_user_token_proxies", lambda: sorted(set(proxy_of.values()))
        )
        monkeypatch.setattr(app_mod, "_token_check_proxy", lambda t: proxy_of.get(t))
        monkeypatch.setattr(app_mod, "_selfbot_identity", AsyncMock(return_value=None))

    def _tracker(self, monkeypatch, *, delay=0.02, fail=(), member=None):
        """A fake _selfbot_in_guild recording how many checks overlap, overall and per proxy."""
        import asyncio
        import copycord.admin.app as app_mod

        state = {"active": 0, "max": 0, "per_proxy": {}, "max_per_proxy": {}, "calls": []}

        async def fake_in_guild(token, gid, proxy=None):
            state["calls"].append(token)
            state["active"] += 1
            state["max"] = max(state["max"], state["active"])
            n = state["per_proxy"].get(proxy, 0) + 1
            state["per_proxy"][proxy] = n
            state["max_per_proxy"][proxy] = max(state["max_per_proxy"].get(proxy, 0), n)
            try:
                await asyncio.sleep(delay(token) if callable(delay) else delay)
                if token in fail:
                    raise RuntimeError("network down")
                return True if member is None else token in member
            finally:
                state["active"] -= 1
                state["per_proxy"][proxy] -= 1

        monkeypatch.setattr(app_mod, "_selfbot_in_guild", fake_in_guild)
        return state

    def _store(self, mid, tokens):
        return [db.add_mapping_token(mid, t) for t in tokens]

    @pytest.mark.asyncio
    async def test_verify_keeps_stored_order(self, client, monkeypatch):
        mid = self._mapping()
        self._store(mid, [f"tok{i:08d}" for i in range(6)])
        rows = db.list_mapping_tokens(mid)
        stored_ids = [r["token_id"] for r in rows]
        tokens = [r["token_value"] for r in rows]
        self._proxies(monkeypatch, {t: f"http://p{i % 3}.test:1" for i, t in enumerate(tokens)})
        # Later tokens finish first, and only even ones are members.
        self._tracker(
            monkeypatch,
            delay=lambda t: 0.06 - 0.01 * tokens.index(t),
            member={t for i, t in enumerate(tokens) if i % 2 == 0},
        )

        resp = await client.post(f"/api/guild-mappings/{mid}/user-tokens/verify")
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] == 6
        assert body["working"] == 3
        assert body["broken"] == 3
        assert [r["id"] for r in body["results"]] == stored_ids
        assert [r["ok"] for r in body["results"]] == [True, False] * 3
        assert set(body["results"][0]) == {"id", "masked", "username", "ok"}

    @pytest.mark.asyncio
    async def test_verify_serialises_per_proxy_and_overlaps_across_proxies(self, client, monkeypatch):
        tokens = [f"tok{i:08d}" for i in range(6)]
        proxy_of = {t: ("http://a.test:1" if i < 3 else "http://b.test:1") for i, t in enumerate(tokens)}
        self._proxies(monkeypatch, proxy_of)
        state = self._tracker(monkeypatch)
        mid = self._mapping()
        self._store(mid, tokens)

        resp = await client.post(f"/api/guild-mappings/{mid}/user-tokens/verify")
        assert resp.json()["working"] == 6
        # Never two checks at once on one proxy, but the two proxies did run together.
        assert state["max_per_proxy"] == {"http://a.test:1": 1, "http://b.test:1": 1}
        assert state["max"] == 2

    @pytest.mark.asyncio
    async def test_verify_respects_the_concurrency_cap(self, client, monkeypatch):
        import copycord.admin.app as app_mod

        monkeypatch.setattr(app_mod, "TOKEN_CHECK_CONCURRENCY", 3)
        tokens = [f"tok{i:08d}" for i in range(10)]
        self._proxies(monkeypatch, {t: f"http://p{i}.test:1" for i, t in enumerate(tokens)})
        state = self._tracker(monkeypatch)
        mid = self._mapping()
        self._store(mid, tokens)

        resp = await client.post(f"/api/guild-mappings/{mid}/user-tokens/verify")
        assert resp.json()["working"] == 10
        assert state["max"] == 3

    @pytest.mark.asyncio
    async def test_verify_one_failure_does_not_abort_the_rest(self, client, monkeypatch):
        mid = self._mapping()
        self._store(mid, [f"tok{i:08d}" for i in range(4)])
        tokens = [r["token_value"] for r in db.list_mapping_tokens(mid)]
        self._proxies(monkeypatch, {t: "http://a.test:1" for t in tokens})
        state = self._tracker(monkeypatch, delay=0, fail={tokens[1]})

        resp = await client.post(f"/api/guild-mappings/{mid}/user-tokens/verify")
        assert resp.status_code == 200
        body = resp.json()
        assert [r["ok"] for r in body["results"]] == [True, False, True, True]
        assert (body["working"], body["broken"]) == (3, 1)
        assert state["calls"] == tokens

    @pytest.mark.asyncio
    async def test_verify_without_proxies_is_refused(self, client, monkeypatch):
        self._proxies(monkeypatch, {})
        state = self._tracker(monkeypatch)
        mid = self._mapping()
        self._store(mid, ["tokaaaaaaaa"])

        resp = await client.post(f"/api/guild-mappings/{mid}/user-tokens/verify")
        assert resp.status_code == 400
        assert resp.json() == {"ok": False, "error": PROXIES_REQUIRED}
        assert state["calls"] == []

    @pytest.mark.asyncio
    async def test_verify_use_proxies_true_without_proxies_is_refused(self, client, monkeypatch):
        self._proxies(monkeypatch, {})
        state = self._tracker(monkeypatch)
        mid = self._mapping({"USER_TOKEN_USE_PROXIES": False})
        self._store(mid, ["tokaaaaaaaa"])

        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/verify", json={"use_proxies": True}
        )
        assert resp.status_code == 400
        assert resp.json() == {"ok": False, "error": PROXIES_REQUIRED}
        assert state["calls"] == []

    @pytest.mark.asyncio
    async def test_verify_use_proxies_false_checks_direct(self, client, monkeypatch):
        self._no_proxy_lookups(monkeypatch)
        state = self._tracker(monkeypatch, delay=0)
        mid = self._mapping()
        self._store(mid, ["tokaaaaaaaa", "tokbbbbbbbb"])

        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/verify", json={"use_proxies": False}
        )
        assert resp.status_code == 200
        assert resp.json()["working"] == 2
        assert set(state["max_per_proxy"]) == {None}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("use_proxies", [True, False])
    async def test_verify_without_a_body_follows_the_mapping(self, client, monkeypatch, use_proxies):
        import copycord.admin.app as app_mod

        if use_proxies:
            self._proxies(monkeypatch, {"tokaaaaaaaa": "http://a.test:1"})
        else:
            self._no_proxy_lookups(monkeypatch)
        state = self._tracker(monkeypatch, delay=0)
        mid = self._mapping({"USER_TOKEN_USE_PROXIES": use_proxies})
        self._store(mid, ["tokaaaaaaaa"])
        assert app_mod._mapping_uses_proxies(mid) is use_proxies

        resp = await client.post(f"/api/guild-mappings/{mid}/user-tokens/verify")
        assert resp.status_code == 200
        assert resp.json()["working"] == 1
        assert set(state["max_per_proxy"]) == {"http://a.test:1" if use_proxies else None}

    @pytest.mark.asyncio
    async def test_verify_direct_keeps_order_isolates_failures_and_caps_concurrency(self, client, monkeypatch):
        import copycord.admin.app as app_mod

        self._no_proxy_lookups(monkeypatch)
        mid = self._mapping()
        self._store(mid, [f"tok{i:08d}" for i in range(10)])
        rows = db.list_mapping_tokens(mid)
        stored_ids = [r["token_id"] for r in rows]
        tokens = [r["token_value"] for r in rows]
        state = self._tracker(
            monkeypatch,
            delay=lambda t: 0.05 - 0.004 * tokens.index(t),
            fail={tokens[3]},
            member=set(tokens) - {tokens[6]},
        )

        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/verify", json={"use_proxies": False}
        )
        assert resp.status_code == 200
        body = resp.json()
        assert [r["id"] for r in body["results"]] == stored_ids
        assert [r["ok"] for r in body["results"]] == [i not in (3, 6) for i in range(10)]
        assert (body["working"], body["broken"]) == (8, 2)
        assert sorted(state["calls"]) == sorted(tokens)
        assert state["max"] == app_mod.DIRECT_CHECK_CONCURRENCY == 3

    @pytest.mark.asyncio
    async def test_add_and_bulk_add_with_the_setting_off_need_no_proxies(self, client, monkeypatch):
        self._no_proxy_lookups(monkeypatch)
        state = self._tracker(monkeypatch, delay=0)
        mid = self._mapping({"USER_TOKEN_USE_PROXIES": False})

        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens", json={"token": "tokaaaaaaaa"}
        )
        assert resp.status_code == 200, resp.text
        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/bulk",
            json={"tokens": "tokbbbbbbbb\ntokcccccccc"},
        )
        assert resp.status_code == 200, resp.text
        assert resp.json()["added"] == 2
        assert set(state["max_per_proxy"]) == {None}
        assert {r["token_value"] for r in db.list_mapping_tokens(mid)} == {
            "tokaaaaaaaa", "tokbbbbbbbb", "tokcccccccc"
        }

    @pytest.mark.asyncio
    async def test_bulk_add_runs_in_parallel_and_keeps_input_order(self, client, monkeypatch):
        import copycord.admin.app as app_mod

        tokens = [f"tok{i:08d}" for i in range(6)]
        proxy_of = {t: ("http://a.test:1" if i % 2 else "http://b.test:1") for i, t in enumerate(tokens)}
        self._proxies(monkeypatch, proxy_of)
        state = self._tracker(monkeypatch, fail={tokens[2]}, member=set(tokens) - {tokens[4]})
        mid = self._mapping()
        self._store(mid, [tokens[5]])

        resp = await client.post(
            f"/api/guild-mappings/{mid}/user-tokens/bulk", json={"tokens": "\n".join(tokens)}
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] == 6
        assert body["added"] == 3
        assert [r["status"] for r in body["results"]] == [
            "added", "added", "error", "added", "invalid", "duplicate"
        ]
        assert [r["masked"] for r in body["results"]] == [app_mod._mask_token(t) for t in tokens]
        assert state["max_per_proxy"] == {"http://a.test:1": 1, "http://b.test:1": 1}
        assert state["max"] == 2
        stored = {r["token_value"] for r in db.list_mapping_tokens(mid)}
        assert stored == {tokens[5], tokens[0], tokens[1], tokens[3]}
