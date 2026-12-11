"""Snapshot.Message.resolve_via_snapshot fetches through bot.http, the client role's HTTPClient.

bot.http.get is faked with a recording stand-in. No network.
"""
import logging
from types import SimpleNamespace

import pytest

from copycord.client.message_utils import Snapshot
from copycord.selfclient.errors import HTTPException, RateLimited

CHAT = 300000000000000001
MSG = 500000000000000001
OTHER = 500000000000000009
PATH = f"/channels/{CHAT}/messages"


def _snap(text):
    return [{"message": {"content": text, "attachments": [], "embeds": [], "stickers": []}}]


def _page(*entries):
    """A message page; each entry is (id, snapshot text or None)."""
    return [
        {"id": str(mid), **({"message_snapshots": _snap(text)} if text else {})}
        for mid, text in entries
    ]


class _FakeHTTP:
    """Answers GET calls in order: a value is returned, an exception is raised."""

    def __init__(self, *answers):
        self.answers = list(answers)
        self.calls = []

    async def get(self, path, **kw):
        self.calls.append((path, dict(kw.get("params") or {})))
        ans = self.answers.pop(0)
        if isinstance(ans, BaseException):
            raise ans
        return ans


def _bot(http):
    return SimpleNamespace(http=http)


def _wrapper(snapshots=None):
    w = SimpleNamespace(
        id=MSG,
        channel=SimpleNamespace(id=CHAT),
        content="",
        attachments=[],
        embeds=[],
        stickers=[],
        author=None,
        guild=None,
        type=None,
        _data={},
    )
    if snapshots is not None:
        w.message_snapshots = snapshots
    return w


def _err(status):
    return HTTPException(status, {"message": "nope"}, method="GET", path=PATH)


class TestResolveViaSnapshot:

    @pytest.mark.asyncio
    async def test_local_snapshot_makes_no_request(self):
        http = _FakeHTTP()
        found = await Snapshot.Message.resolve_via_snapshot(
            _bot(http), _wrapper(_snap("local text"))
        )
        assert found.content == "local text"
        assert http.calls == []

    @pytest.mark.asyncio
    async def test_around_page_hit_stops_before_the_scan(self):
        http = _FakeHTTP(_page((OTHER, "wrong"), (MSG, "forwarded")))
        found = await Snapshot.Message.resolve_via_snapshot(_bot(http), _wrapper())
        assert found.content == "forwarded"
        assert http.calls == [(PATH, {"around": MSG, "limit": 1})]

    @pytest.mark.asyncio
    async def test_scan_page_is_used_when_around_has_no_snapshot(self):
        http = _FakeHTTP(
            _page((MSG, None)),
            _page((OTHER, "wrong"), (MSG, "from the scan")),
        )
        found = await Snapshot.Message.resolve_via_snapshot(_bot(http), _wrapper(), limit=25)
        assert found.content == "from the scan"
        assert http.calls == [
            (PATH, {"around": MSG, "limit": 1}),
            (PATH, {"limit": 25}),
        ]

    @pytest.mark.asyncio
    async def test_default_scan_limit_is_50(self):
        http = _FakeHTTP([], [])
        await Snapshot.Message.resolve_via_snapshot(_bot(http), _wrapper())
        assert http.calls[1] == (PATH, {"limit": 50})

    @pytest.mark.asyncio
    async def test_around_failure_falls_through_to_the_scan(self):
        for failure in (_err(403), _err(500), RuntimeError("boom")):
            http = _FakeHTTP(failure, _page((MSG, "from the scan")))
            found = await Snapshot.Message.resolve_via_snapshot(_bot(http), _wrapper())
            assert found.content == "from the scan"
            assert len(http.calls) == 2

    @pytest.mark.asyncio
    async def test_rate_limited_around_falls_through_to_the_scan(self):
        limited = RateLimited(2, {"retry_after": 2}, method="GET", path=PATH)
        http = _FakeHTTP(limited, _page((MSG, "from the scan")))
        found = await Snapshot.Message.resolve_via_snapshot(_bot(http), _wrapper())
        assert found.content == "from the scan"

    @pytest.mark.asyncio
    async def test_scan_http_error_is_none(self):
        for status in (401, 403, 404, 429, 500, 0):
            http = _FakeHTTP([], _err(status))
            assert await Snapshot.Message.resolve_via_snapshot(_bot(http), _wrapper()) is None
            assert len(http.calls) == 2

    @pytest.mark.asyncio
    async def test_scan_unexpected_exception_is_none(self):
        http = _FakeHTTP([], RuntimeError("curl_cffi is not installed"))
        assert await Snapshot.Message.resolve_via_snapshot(_bot(http), _wrapper()) is None

    @pytest.mark.asyncio
    async def test_message_missing_from_the_scan_is_none(self):
        http = _FakeHTTP([], _page((OTHER, "wrong")))
        assert await Snapshot.Message.resolve_via_snapshot(_bot(http), _wrapper()) is None

    @pytest.mark.asyncio
    async def test_message_without_a_usable_snapshot_is_none(self):
        http = _FakeHTTP(_page((MSG, None)), _page((MSG, None)))
        assert await Snapshot.Message.resolve_via_snapshot(_bot(http), _wrapper()) is None

    @pytest.mark.asyncio
    async def test_non_list_pages_are_none(self):
        http = _FakeHTTP(None, None)
        assert await Snapshot.Message.resolve_via_snapshot(_bot(http), _wrapper()) is None

    @pytest.mark.asyncio
    async def test_no_http_client_on_the_bot_is_none(self):
        assert await Snapshot.Message.resolve_via_snapshot(SimpleNamespace(), _wrapper()) is None

    @pytest.mark.asyncio
    async def test_missing_ids_make_no_request(self):
        http = _FakeHTTP()
        wrapper = _wrapper()
        wrapper.channel = None
        assert await Snapshot.Message.resolve_via_snapshot(_bot(http), wrapper) is None
        assert http.calls == []

    @pytest.mark.asyncio
    async def test_failures_are_logged_at_debug(self, caplog):
        log = logging.getLogger("test.forward-snapshot")
        http = _FakeHTTP(_err(403), _err(500))
        with caplog.at_level(logging.DEBUG, logger=log.name):
            assert (
                await Snapshot.Message.resolve_via_snapshot(_bot(http), _wrapper(), logger=log)
                is None
            )
        assert "[forward-snapshot] GET" in caplog.text
        assert "-> 403" in caplog.text
        assert "-> 500" in caplog.text
