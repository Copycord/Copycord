# =============================================================================
#  Copycord
#  Copyright (C) 2026 github.com/Copycord
#
#  This source code is released under the GNU Affero General Public License
#  version 3.0. A copy of the license is available at:
#  https://www.gnu.org/licenses/agpl-3.0.en.html
# =============================================================================


from __future__ import annotations

import asyncio
import json
import logging
import random
import re
import threading
import time
from typing import TYPE_CHECKING, Callable, Optional

import aiohttp
from curl_cffi import CurlMime
from curl_cffi.requests.exceptions import RequestException as CurlRequestException

from copycord.common import traffic_capture
from copycord.common.env import is_dev
from copycord.common.exit_timezone import note_token_proxy
from copycord.common.proxy_pool import get_pool as get_proxy_pool
from copycord.common.selfbot_headers import (
    SUPPRESSED_PROFILE_HEADERS,
    _token_log_id,
    build_headers,
    channel_referer,
    close_tls_session,
    context_properties,
    get_tls_session,
)
from copycord.common.token_proxy import (
    USE_PROXY,
    NoProxyAvailable,
    resolve_use_proxy,
    warn_no_proxy,
)

if TYPE_CHECKING:
    from copycord.server.token_pool import TokenSessionPool

DISCORD_API_BASE = "https://discord.com/api/v9"


_CHAT_INPUT_CONTEXT = context_properties("chat_input")


MAX_CONTENT_LEN = 2000
MAX_UPLOAD_BYTES = 25 * 1024 * 1024


MAX_429_RETRIES = 5
MAX_NET_RETRIES = 3


def _reply_bits(reply_to: Optional[dict]) -> dict:
    """Payload fields that turn a message POST into a native reply.

    ``allowed_mentions`` is spelled out rather than left off: a reply pings the
    author it answers by default, which a clone should never do. ``parse``
    lists every type so mentions inside the content keep behaving exactly as
    they do on a non-reply send: omitting it would silently make them inert.
    """
    if not reply_to:
        return {}

    try:
        message_id = int(reply_to.get("message_id") or 0)
        channel_id = int(reply_to.get("channel_id") or 0)
    except (TypeError, ValueError):
        return {}
    if not message_id or not channel_id:
        return {}

    ref = {}
    try:
        guild_id = int(reply_to.get("guild_id") or 0)
    except (TypeError, ValueError):
        guild_id = 0
    if guild_id:
        ref["guild_id"] = str(guild_id)
    ref["channel_id"] = str(channel_id)
    ref["message_id"] = str(message_id)

    return {
        "message_reference": ref,
        "allowed_mentions": {
            "parse": ["users", "roles", "everyone"],
            "replied_user": False,
        },
    }


CUSTOM_EMOJI_RE = re.compile(r"<(a?):(\w+):(\d+)>")
_EMOJI_WITH_LEADING_SPACE_RE = re.compile(r" ?<(a?):(\w+):(\d+)>")


_NITRO_PREMIUM_TYPES = {1, 2, 3}


def strip_unusable_emoji(text: str, usable_ids: set) -> str:
    """Drop custom emoji an account without Nitro cannot render.

    Discord does not reject these; it strips the `<...>` wrapper and delivers
    the bare `:name:`, so the cloned message reads "Hello all :wave:". Removing
    them is closer to the original than leaving the shortcode behind.

    Kept: static emoji owned by the guild being posted into: any member may
    use those. Dropped: animated emoji, which need Nitro anywhere, and any
    emoji belonging to another guild, which is what an uncloned one still is.
    """
    if not text:
        return text

    def repl(m: re.Match) -> str:
        animated, _name, raw_id = m.groups()
        if animated:
            return ""
        try:
            return m.group(0) if int(raw_id) in usable_ids else ""
        except (TypeError, ValueError):
            return ""

    return _EMOJI_WITH_LEADING_SPACE_RE.sub(repl, text).strip()


_DISCORD_EPOCH_MS = 1420070400000


_nonce_lock = threading.Lock()
_last_nonce = 0


def _message_nonce() -> str:
    """A per-message nonce shaped like the client's.

    The real client always sends one; Discord uses it to dedupe a retry and to
    match the optimistic echo it already rendered. It must be unique per
    message, or a resend can be swallowed as a duplicate.
    """
    global _last_nonce
    ms = int(time.time() * 1000) - _DISCORD_EPOCH_MS
    nonce = (ms << 22) | random.getrandbits(22)
    # Two sends in the same millisecond can draw the same 22 random bits;
    # keep the sequence strictly increasing so a nonce never repeats.
    with _nonce_lock:
        if nonce <= _last_nonce:
            nonce = _last_nonce + 1
        _last_nonce = nonce
    return str(nonce)


_BEFORE_FLAGS = ("message_reference", "allowed_mentions")


def message_payload(content: str, extra: Optional[dict] = None) -> dict:
    """The JSON body the desktop client posts for a message.

    Key order follows real captures, which are not uniform: a reply carries
    message_reference and allowed_mentions ahead of ``flags``, while an
    attachment or sticker send carries its field after it.
    """
    payload = {
        "mobile_network_type": "unknown",
        "content": content or "",
        "nonce": _message_nonce(),
        "tts": False,
    }
    extra = extra or {}
    for key in _BEFORE_FLAGS:
        if key in extra:
            payload[key] = extra[key]
    payload["flags"] = 0
    for key, value in extra.items():
        if key not in _BEFORE_FLAGS:
            payload[key] = value
    return payload


SEND_OK = "ok"
SEND_NOT_FOUND = "not_found"
SEND_DEAD = "dead"
SEND_UNDELIVERABLE = "undeliverable"
SEND_RATE_LIMITED = "rate_limited"
SEND_TRANSIENT = "transient"
SEND_UNSUPPORTED = "unsupported"
SEND_NO_TOKENS = "no_tokens"

# How long a send waits for its account's gateway session, polling every ONLINE_POLL seconds.
ONLINE_WAIT = 20.0
ONLINE_POLL = 0.25
# One "not online" warning per token per this many seconds.
_OFFLINE_WARN_INTERVAL = 60.0


async def _sleep(seconds: float) -> None:
    """The online wait's sleep; tests patch it so they need no real time."""
    await asyncio.sleep(seconds)


def _leased_proxy(token: str, use_proxy: bool = USE_PROXY) -> Optional[str]:
    """The token's proxy for this request; NoProxyAvailable if the lease is gone, so nothing goes direct.

    None without asking the pool when the token goes direct (``resolve_use_proxy``).
    """
    if not resolve_use_proxy(token, use_proxy):
        return None
    proxy = get_proxy_pool().current(token)
    if not proxy:
        raise NoProxyAvailable("token lost its proxy lease")
    return proxy


# Dev mode's traffic record (traffic_capture.py). Each helper is a no-op when the
# recorder is None and never raises into a send: a failure only logs at debug.
_capture_log = logging.getLogger("server.token_sender.capture")


def _capture_for(token: str):
    try:
        if not is_dev():
            return None
        return traffic_capture.recorder_for(token)
    except Exception:
        _capture_log.debug("traffic capture unavailable", exc_info=True)
        return None


def _capture_request(capture, method: str, url: str, headers: dict, kwargs: dict) -> Optional[str]:
    """One request attempt with the headers and body handed to curl_cffi.

    A multipart body is recorded as its field names and parsed payload_json
    (the builders leave them on the CurlMime as _capture_body), never file bytes.
    """
    if capture is None:
        return None
    try:
        if "json" in kwargs:
            body, has_body = kwargs["json"], True
        elif "multipart" in kwargs:
            body = getattr(kwargs["multipart"], "_capture_body", None) or {"multipart": None}
            has_body = True
        else:
            body, has_body = None, False
        return capture.request(method, url, headers, body=body, has_body=has_body)
    except Exception:
        _capture_log.debug("traffic capture request failed", exc_info=True)
        return None


def _capture_response(capture, rid: Optional[str], status) -> None:
    if capture is None:
        return
    try:
        capture.response(rid, status)
    except Exception:
        _capture_log.debug("traffic capture response failed", exc_info=True)


def _capture_failed(capture, rid: Optional[str], error) -> None:
    if capture is None:
        return
    try:
        capture.failed(rid, error)
    except Exception:
        _capture_log.debug("traffic capture failure record failed", exc_info=True)


def _note_multipart(mime, fields: list, payload) -> None:
    """What _capture_request records for this multipart body."""
    try:
        mime._capture_body = {"multipart": fields, "payload_json": payload}
    except Exception:
        _capture_log.debug("traffic capture multipart note failed", exc_info=True)


class UserTokenSender:
    def __init__(
        self,
        *,
        db,
        ratelimit,
        action_type,
        session_provider: Callable[[], aiohttp.ClientSession],
        logger,
        pool: Optional["TokenSessionPool"] = None,
    ):
        self._db = db
        self._ratelimit = ratelimit
        self._action = action_type
        self._session_provider = session_provider
        self._log = logger
        # The warm gateway pool; None keeps every send path REST-only, as before.
        self._pool = pool
        # (token_id, token_value) pairs the pool reported dead and we benched.
        self._pool_dead_synced: set = set()
        self._sticky_author_token: dict = {}
        self._pace_locks: dict = {}
        self._token_locks: dict = {}
        self._token_cooldown: dict = {}

        self._token_last_seen: dict = {}
        self._channel_last_seen: dict = {}
        self._author_last_seen: dict = {}

        self._dead_tokens: set = set()
        # token_id -> monotonic time of its last "not online" warning.
        self._offline_warned: dict = {}

        self._nitro_by_token: dict = {}

    async def send(
        self,
        *,
        mapping_id: Optional[str],
        target_channel_id: int,
        content: Optional[str],
        embeds: Optional[list] = None,
        attachments: Optional[list] = None,
        sticker_ids: Optional[list] = None,
        author_id=None,
        typing: bool = False,
        min_delay: float = 0.0,
        max_delay: float = 0.0,
        links_only: bool = False,
        forced_token_id: Optional[str] = None,
        sticky_exclusive: bool = False,
        use_proxy: bool = USE_PROXY,
        sent_as: Optional[list] = None,
        sent_ids: Optional[list] = None,
        reply_to: Optional[dict] = None,
        guild_id=None,
    ) -> str:
        """Post a message into ``target_channel_id`` (a channel or thread in the clone
        guild) as one of the mapping's user tokens. Returns a ``SEND_*`` status.

        ``reply_to``: ``{"message_id", "channel_id", "guild_id"}`` of the cloned
        message this one answers. Tokens are real accounts, so this posts an
        actual Discord reply rather than the link header webhooks have to use.

        ``sent_as``: optional list the account label that delivered the
        message is appended to. An out-param rather than a richer return
        value because the ``SEND_*`` string is compared directly at every
        call site; this lets the caller fold "which account sent it" into
        its own log line instead of us emitting a near-duplicate one here.

        ``sent_ids``: same idea, receiving a ``(message_id, token_id)`` pair.
        The caller records it, which is what makes a later message able to
        reply to this one, and what lets an edit or delete go out as the same
        account Discord requires.
        """
        if not mapping_id or not target_channel_id:
            return SEND_NO_TOKENS

        try:
            tokens = self._filter_dead(
                self._db.get_enabled_mapping_tokens(str(mapping_id)) or []
            )
        except Exception:
            self._log.exception(
                "[user-send] Failed to load tokens for mapping %s", mapping_id
            )
            return SEND_NO_TOKENS
        if self._sync_pool_dead(tokens):
            tokens = self._filter_dead(tokens)

        if not tokens:
            return SEND_NO_TOKENS

        text = self._compose_text(content, embeds)
        atts = [a for a in (attachments or []) if isinstance(a, dict) and a.get("url")]
        stkr_ids = [str(s) for s in (sticker_ids or []) if s]

        if not text and not atts and not stkr_ids:
            return SEND_UNSUPPORTED

        chan = int(target_channel_id)

        atts_to_upload = [] if links_only else atts

        if forced_token_id is not None:
            forced = [
                t for t in tokens if str(t.get("token_id")) == str(forced_token_id)
            ]
            if sticky_exclusive:

                order = forced
            else:
                rest = [
                    t for t in tokens if str(t.get("token_id")) != str(forced_token_id)
                ]
                order = forced + rest
        else:
            order = self._order_tokens(tokens, chan, author_id, mapping_id)
        exclusive = forced_token_id is not None and sticky_exclusive

        type_token = self._first_value(order)

        async def _deliver() -> str:
            # Waits here, inside the channel's turn, so a later message cannot overtake it.
            ready = await self._online_only(order, exclusive=exclusive)
            if not ready:
                return SEND_NO_TOKENS
            if not exclusive:
                await self._acquire_online(ready)
            await self._pace_channel(
                chan,
                min_delay,
                max_delay,
                typing=typing,
                token=self._first_value(ready),
                use_proxy=use_proxy,
            )
            last = SEND_NO_TOKENS
            for tok in ready:
                token_value = (tok.get("token_value") or "").strip()
                if not token_value:
                    continue
                cloned_mid = None
                try:
                    status, cloned_mid = await self._send_with_token(
                        token_value,
                        chan,
                        text,
                        atts_to_upload,
                        sticker_ids=stkr_ids,
                        use_proxy=use_proxy,
                        reply_to=reply_to,
                        guild_id=guild_id,
                    )
                except Exception:
                    self._log.exception(
                        "[user-send] Unexpected error sending to channel %s",
                        target_channel_id,
                    )
                    status = SEND_TRANSIENT

                if status == SEND_OK:
                    tid = tok.get("token_id")
                    if tid:
                        try:
                            self._db.increment_mapping_token_usage(tid)
                        except Exception:
                            pass
                    if sent_as is not None:
                        sent_as.append(tok.get("username") or tok.get("token_id"))
                    if sent_ids is not None and cloned_mid:

                        sent_ids.append((cloned_mid, tid))
                    return SEND_OK
                if status == SEND_DEAD:

                    self._mark_token_dead(tok)
                last = status

            self._log.debug(
                "[user-send] token(s) could not deliver to channel %s (%s)",
                target_channel_id,
                last,
            )
            return last

        if self._pool is not None or (typing and type_token) or float(max_delay or 0.0) > 0:
            async with self._chan_lock(chan):
                return await _deliver()
        return await _deliver()

    def _token_value_for(
        self, mapping_id: Optional[str], token_id: Optional[str]
    ) -> Optional[str]:
        """The token value behind a stored token id, if it is still usable."""
        if not mapping_id or not token_id:
            return None
        try:
            tokens = self._filter_dead(
                self._db.get_enabled_mapping_tokens(str(mapping_id)) or []
            )
        except Exception:
            self._log.exception(
                "[user-send] Failed to load tokens for mapping %s", mapping_id
            )
            return None
        for t in tokens:
            if str(t.get("token_id")) == str(token_id):
                return (t.get("token_value") or "").strip() or None
        return None

    async def edit_message(
        self,
        *,
        mapping_id: Optional[str],
        channel_id: int,
        message_id: int,
        token_id: Optional[str],
        content: Optional[str],
        embeds: Optional[list] = None,
        use_proxy: bool = USE_PROXY,
        guild_id=None,
    ) -> str:
        """Edit a message, as the account that posted it.

        Discord only lets an author edit their own message, so this is not a
        "pick any token" operation the way sending is; it needs the exact
        account recorded when the message went out.
        """
        token = self._token_value_for(mapping_id, token_id)
        if not token:
            return SEND_NO_TOKENS

        text = self._compose_text(content, embeds)
        if len(text) > MAX_CONTENT_LEN:
            text = text[: MAX_CONTENT_LEN - 1] + "…"

        status, _ = await self._request_with_token(
            token,
            f"{DISCORD_API_BASE}/channels/{channel_id}/messages/{message_id}",
            method="PATCH",
            # The web client's edit carries the content and nothing else.
            json_body={"content": text},
            timeout=30,
            ctx=f"editing message {message_id}",
            use_proxy=use_proxy,
            referer=channel_referer(channel_id, guild_id),
            not_found_status=SEND_NOT_FOUND,
        )
        return status

    async def delete_message(
        self,
        *,
        mapping_id: Optional[str],
        channel_id: int,
        message_id: int,
        token_id: Optional[str],
        use_proxy: bool = USE_PROXY,
        guild_id=None,
    ) -> str:
        """Delete a message, as the account that posted it.

        Returns ``SEND_NOT_FOUND`` when it is already gone, which the caller
        treats as success; the desired end state is the same.
        """
        token = self._token_value_for(mapping_id, token_id)
        if not token:
            return SEND_NO_TOKENS

        status, _ = await self._request_with_token(
            token,
            f"{DISCORD_API_BASE}/channels/{channel_id}/messages/{message_id}",
            method="DELETE",
            timeout=30,
            ctx=f"deleting message {message_id}",
            use_proxy=use_proxy,
            referer=channel_referer(channel_id, guild_id),
            not_found_status=SEND_NOT_FOUND,
        )
        return status

    async def create_forum_thread(
        self,
        *,
        mapping_id: Optional[str],
        forum_channel_id: int,
        thread_name: str,
        content: Optional[str],
        embeds: Optional[list] = None,
        attachments: Optional[list] = None,
        sticker_ids: Optional[list] = None,
        applied_tag_ids: Optional[list] = None,
        auto_archive_duration: int = 60,
        author_id=None,
        min_delay: float = 0.0,
        max_delay: float = 0.0,
        links_only: bool = False,
        forced_token_id: Optional[str] = None,
        sticky_exclusive: bool = False,
        use_proxy: bool = USE_PROXY,
    ) -> Optional[int]:
        """Create a forum thread whose starter message is authored by one of the mapping's user tokens."""
        if not mapping_id or not forum_channel_id or not thread_name:
            return None

        try:
            tokens = self._filter_dead(
                self._db.get_enabled_mapping_tokens(str(mapping_id)) or []
            )
        except Exception:
            self._log.exception(
                "[user-send] Failed to load tokens for mapping %s", mapping_id
            )
            return None
        if self._sync_pool_dead(tokens):
            tokens = self._filter_dead(tokens)
        if not tokens:
            return None

        text = self._compose_text(content, embeds)
        atts = [a for a in (attachments or []) if isinstance(a, dict) and a.get("url")]
        stkr_ids = [str(s) for s in (sticker_ids or []) if s]

        if not text and not atts and not stkr_ids:
            return None

        forum_id = int(forum_channel_id)
        atts_to_upload = [] if links_only else atts
        tag_ids = [str(t) for t in (applied_tag_ids or []) if t]

        if forced_token_id is not None:
            forced = [
                t for t in tokens if str(t.get("token_id")) == str(forced_token_id)
            ]
            if sticky_exclusive:
                order = forced
            else:
                rest = [
                    t for t in tokens if str(t.get("token_id")) != str(forced_token_id)
                ]
                order = forced + rest
        else:
            order = self._order_tokens(tokens, forum_id, author_id, mapping_id)
        exclusive = forced_token_id is not None and sticky_exclusive

        if self._pool is None:
            return await self._create_forum_with(
                order, forum_id, thread_name, text, atts_to_upload, stkr_ids, tag_ids,
                auto_archive_duration, min_delay, max_delay, exclusive, use_proxy,
            )
        # Waits inside the channel's turn, so a later post cannot overtake it.
        async with self._chan_lock(forum_id):
            return await self._create_forum_with(
                order, forum_id, thread_name, text, atts_to_upload, stkr_ids, tag_ids,
                auto_archive_duration, min_delay, max_delay, exclusive, use_proxy,
            )

    async def _create_forum_with(
        self, order, forum_id, thread_name, text, atts_to_upload, stkr_ids, tag_ids,
        auto_archive_duration, min_delay, max_delay, exclusive, use_proxy,
    ) -> Optional[int]:
        """create_forum_thread's delivery: wait for the account, pace, then post."""
        order = await self._online_only(order, exclusive=exclusive)
        if not order:
            return None
        if not exclusive:
            await self._acquire_online(order)

        await self._pace_channel(forum_id, min_delay, max_delay)

        for tok in order:
            token_value = (tok.get("token_value") or "").strip()
            if not token_value:
                continue
            try:
                new_id = await self._create_thread_with_token(
                    token_value,
                    forum_id,
                    thread_name,
                    text,
                    atts_to_upload,
                    sticker_ids=stkr_ids,
                    applied_tag_ids=tag_ids,
                    auto_archive_duration=auto_archive_duration,
                    use_proxy=use_proxy,
                )
            except Exception:
                self._log.exception(
                    "[user-send] Unexpected error creating forum thread in %s",
                    forum_id,
                )
                new_id = None

            if new_id:
                tid = tok.get("token_id")
                if tid:
                    try:
                        self._db.increment_mapping_token_usage(tid)
                    except Exception:
                        pass
                self._log.debug(
                    "[user-send] Created forum thread %s in channel %s as %s",
                    new_id,
                    forum_id,
                    tok.get("username") or tok.get("token_id"),
                )
                return new_id

        self._log.debug(
            "[user-send] All %d token(s) failed to create forum thread in %s; "
            "falling back to webhook",
            len(order),
            forum_id,
        )
        return None

    async def create_text_thread(
        self,
        *,
        mapping_id: Optional[str],
        parent_channel_id: int,
        thread_name: str,
        starter_message_id: Optional[int] = None,
        auto_archive_duration: int = 60,
        author_id=None,
        min_delay: float = 0.0,
        max_delay: float = 0.0,
        forced_token_id: Optional[str] = None,
        sticky_exclusive: bool = False,
        use_proxy: bool = USE_PROXY,
    ) -> Optional[int]:
        """Create a text-channel thread as one of the mapping's user tokens."""
        if not mapping_id or not parent_channel_id or not thread_name:
            return None

        try:
            tokens = self._filter_dead(
                self._db.get_enabled_mapping_tokens(str(mapping_id)) or []
            )
        except Exception:
            self._log.exception(
                "[user-send] Failed to load tokens for mapping %s", mapping_id
            )
            return None
        if self._sync_pool_dead(tokens):
            tokens = self._filter_dead(tokens)
        if not tokens:
            return None

        parent_id = int(parent_channel_id)

        if forced_token_id is not None:
            forced = [
                t for t in tokens if str(t.get("token_id")) == str(forced_token_id)
            ]
            if sticky_exclusive:
                order = forced
            else:
                rest = [
                    t for t in tokens if str(t.get("token_id")) != str(forced_token_id)
                ]
                order = forced + rest
        else:
            order = self._order_tokens(tokens, parent_id, author_id, mapping_id)
        exclusive = forced_token_id is not None and sticky_exclusive

        if self._pool is None:
            return await self._create_text_with(
                order, parent_id, thread_name, starter_message_id,
                auto_archive_duration, min_delay, max_delay, exclusive, use_proxy,
            )
        # Waits inside the channel's turn, so a later post cannot overtake it.
        async with self._chan_lock(parent_id):
            return await self._create_text_with(
                order, parent_id, thread_name, starter_message_id,
                auto_archive_duration, min_delay, max_delay, exclusive, use_proxy,
            )

    async def _create_text_with(
        self, order, parent_id, thread_name, starter_message_id,
        auto_archive_duration, min_delay, max_delay, exclusive, use_proxy,
    ) -> Optional[int]:
        """create_text_thread's delivery: wait for the account, pace, then post."""
        order = await self._online_only(order, exclusive=exclusive)
        if not order:
            return None
        if not exclusive:
            await self._acquire_online(order)

        await self._pace_channel(parent_id, min_delay, max_delay)

        for tok in order:
            token_value = (tok.get("token_value") or "").strip()
            if not token_value:
                continue
            try:
                new_id = await self._create_text_thread_with_token(
                    token_value,
                    parent_id,
                    thread_name,
                    starter_message_id=starter_message_id,
                    auto_archive_duration=auto_archive_duration,
                    use_proxy=use_proxy,
                )
            except Exception:
                self._log.exception(
                    "[user-send] Unexpected error creating text thread in %s",
                    parent_id,
                )
                new_id = None

            if new_id:
                tid = tok.get("token_id")
                if tid:
                    try:
                        self._db.increment_mapping_token_usage(tid)
                    except Exception:
                        pass
                self._log.debug(
                    "[user-send] Created text thread %s in channel %s as %s",
                    new_id,
                    parent_id,
                    tok.get("username") or tok.get("token_id"),
                )
                return new_id

        self._log.debug(
            "[user-send] All %d token(s) failed to create text thread in %s; "
            "falling back to bot",
            len(order),
            parent_id,
        )
        return None

    def _filter_dead(self, tokens: list) -> list:
        """Drop tokens already known revoked this run, covering the window before the DB write lands."""
        if not self._dead_tokens:
            return tokens
        return [
            t
            for t in tokens
            if (t.get("token_value") or "").strip() not in self._dead_tokens
        ]

    def _mark_token_dead(self, tok: dict) -> None:
        """Bench a 401'd token for this run and disable it in the DB."""
        token_value = (tok.get("token_value") or "").strip()
        if token_value:
            self._dead_tokens.add(token_value)
        token_id = tok.get("token_id")
        if not token_id:
            return
        try:
            self._db.set_mapping_token_enabled(token_id, False)
        except Exception:
            self._log.exception(
                "[user-send] Failed to disable revoked token %s", token_id
            )
            return
        self._log.warning(
            "[user-send] Token %s returned 401 (revoked); disabled it",
            tok.get("username") or token_id,
        )

    def _sync_pool_dead(self, tokens: list) -> bool:
        """Bench the tokens the warm pool saw rejected (401 or 4004). True if any were.

        The pool already stops a dead token's session by itself, so this only
        carries its verdict into the sender and the DB, once per token.
        """
        if self._pool is None:
            return False
        try:
            dead = self._pool.dead_ids()
        except Exception:
            self._log.debug("[user-send] Pool dead_ids failed", exc_info=True)
            return False
        if not dead:
            return False
        benched = False
        for tok in tokens:
            token_id = tok.get("token_id")
            if token_id is None or str(token_id) not in dead:
                continue
            key = (str(token_id), (tok.get("token_value") or "").strip())
            if key in self._pool_dead_synced:
                continue
            self._pool_dead_synced.add(key)
            self._mark_token_dead(tok)
            benched = True
        return benched

    def _order_tokens(self, tokens: list, chan: int, author_id, mapping_id=None):
        """Return the tokens in the order to try: the author's sticky token first.

        A send with no author id gets the tokens sorted by id, so the first
        available token is always the same one.
        """
        toks = list(tokens)
        if len(toks) <= 1:
            return toks

        ordered = sorted(toks, key=lambda t: str(t.get("token_id")))
        if not author_id:
            return ordered

        ids = [str(t.get("token_id")) for t in ordered]
        key = (str(mapping_id), str(author_id))
        self._author_last_seen[key] = time.monotonic()
        assigned = self._sticky_author_token.get(key)
        if assigned not in ids:
            counts = {tid: 0 for tid in ids}
            for (mid, _aid), tid in self._sticky_author_token.items():
                if mid == str(mapping_id) and tid in counts:
                    counts[tid] += 1
            assigned = min(ids, key=lambda tid: counts[tid])
            self._sticky_author_token[key] = assigned
        idx = ids.index(assigned)
        return ordered[idx:] + ordered[:idx]

    def _online_ids(self) -> set:
        """Token ids whose pool session may send: online with its gateway tab
        focused (or past the pool's grace after READY); empty without a pool or
        when it fails."""
        if self._pool is None:
            return set()
        try:
            sendable = getattr(self._pool, "sendable_ids", None)
            if callable(sendable):
                return set(sendable())
            return set(self._pool.online_ids())
        except Exception:
            self._log.debug("[user-send] Pool online_ids failed", exc_info=True)
            return set()

    @staticmethod
    def _first_value(order: list) -> Optional[str]:
        """The first non-empty token value in ``order``, or None."""
        return next(
            (tv for tv in ((t.get("token_value") or "").strip() for t in order) if tv),
            None,
        )

    async def _online_only(self, order: list, *, exclusive: bool = False) -> list:
        """The tokens of ``order`` with a live gateway session, in order; [] means none may send.

        A token only sends while it is online, so it looks like a real user.
        The head (the sticky or forced account) gets up to ONLINE_WAIT seconds
        to come online; after that the other tokens that are online now are
        used instead. ``exclusive`` allows only the head. Holds no pool lock.
        """
        if self._pool is None:
            return order
        if not order:
            return []
        head = str(order[0].get("token_id"))
        online = self._online_ids()
        polls = int(ONLINE_WAIT / ONLINE_POLL)
        while head not in online and polls > 0:
            await _sleep(ONLINE_POLL)
            polls -= 1
            online = self._online_ids()
        if head not in online:
            self._warn_offline(order[0])
        candidates = order[:1] if exclusive else order
        return [t for t in candidates if str(t.get("token_id")) in online]

    def _warn_offline(self, tok: dict) -> bool:
        """Log one warning per token per minute that it was skipped for being offline. True when it logged."""
        key = str(tok.get("token_id"))
        now = time.monotonic()
        last = self._offline_warned.get(key)
        if last is not None and now - last < _OFFLINE_WARN_INTERVAL:
            return False
        self._offline_warned[key] = now
        self._log.warning(
            "[user-send] Token %s has no focused gateway session after %.0fs; not sending with it",
            tok.get("username") or key,
            ONLINE_WAIT,
        )
        return True

    async def _acquire_online(self, order: list) -> None:
        """Tell the pool which online token this send will try first."""
        if self._pool is None:
            return
        ids = [
            str(t.get("token_id"))
            for t in order
            if t.get("token_id") is not None and (t.get("token_value") or "").strip()
        ]
        if not ids:
            return
        try:
            await self._pool.acquire_online(ids)
        except Exception:
            self._log.debug("[user-send] Pool acquire_online failed", exc_info=True)

    def _chan_lock(self, chan: int) -> asyncio.Lock:
        """Per-channel lock."""
        self._channel_last_seen[chan] = time.monotonic()
        lock = self._pace_locks.get(chan)
        if lock is None:
            lock = asyncio.Lock()
            self._pace_locks[chan] = lock
        return lock

    def _token_lock(self, key: str) -> asyncio.Lock:
        """Per-account lock held across a request so one account's messages take
        strict turns; a rate-limited account holds back its own queued messages
        instead of firing them all and collecting more 429s."""
        self._token_last_seen[key] = time.monotonic()
        lock = self._token_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._token_locks[key] = lock
        return lock

    async def _await_cooldown(self, key: str) -> None:
        """Block until this account's rate-limit cooldown (if any) elapses."""
        delay = self._token_cooldown.get(key, 0.0) - time.monotonic()
        if delay > 0:
            await asyncio.sleep(delay)

    # Never calls pool.reap_idle: keep-online sessions stay warm; the server's pool reconcile decides who is online.
    async def reap_idle_state(self, idle_ttl: float = 3600) -> dict:
        """Drop bookkeeping for tokens, channels and sticky authors idle for idle_ttl seconds.

        These dicts grow without bound over the process lifetime. A reaped key just gets
        fresh state on next use. _token_lock and _chan_lock stamp last-seen before returning
        with no await, so a key in use is never stale here; the .locked() checks are a guard.
        Returns how many entries were reaped per category.
        """
        tokens = self._reap_idle_token_state(idle_ttl)
        channels = self._reap_idle_channel_state(idle_ttl)
        authors = self._reap_idle_author_state(idle_ttl)
        if tokens or channels or authors:
            self._log.debug(
                "[user-send] Reaped idle bookkeeping: %d token(s), %d channel(s), "
                "%d author(s)",
                tokens,
                channels,
                authors,
            )
        return {"tokens": tokens, "channels": channels, "authors": authors}

    def _reap_idle_token_state(self, idle_ttl: float) -> int:
        now = time.monotonic()
        reaped = 0
        for token in [
            k for k, t in list(self._token_last_seen.items()) if now - t >= idle_ttl
        ]:
            lock = self._token_locks.get(token)
            if lock is not None and lock.locked():
                continue
            self._token_locks.pop(token, None)
            self._token_cooldown.pop(token, None)
            self._token_last_seen.pop(token, None)
            # Dev mode only; a token whose gateway still records keeps its capture.
            traffic_capture.stop_if_quiet(token, idle_ttl, "sender idle")
            reaped += 1
        return reaped

    def _reap_idle_channel_state(self, idle_ttl: float) -> int:
        now = time.monotonic()
        reaped = 0
        for chan in [
            k for k, t in list(self._channel_last_seen.items()) if now - t >= idle_ttl
        ]:
            lock = self._pace_locks.get(chan)
            if lock is not None and lock.locked():
                continue
            self._pace_locks.pop(chan, None)
            self._channel_last_seen.pop(chan, None)
            reaped += 1
        return reaped

    def _reap_idle_author_state(self, idle_ttl: float) -> int:

        now = time.monotonic()
        stale = [
            k for k, t in list(self._author_last_seen.items()) if now - t >= idle_ttl
        ]
        for key in stale:
            self._sticky_author_token.pop(key, None)
            self._author_last_seen.pop(key, None)
        return len(stale)

    async def _token_has_nitro(self, token: str, *, use_proxy: bool = USE_PROXY) -> bool:
        """Whether this account may use custom emoji outside their own guild.

        One lookup per account for the life of the process. On any failure we
        answer True, which leaves the message untouched: a wrongly-kept emoji
        renders as `:name:`, while a wrongly-stripped one is gone for good.
        """
        cached = self._nitro_by_token.get(token)
        if cached is not None:
            return cached

        status, data = await self._request_with_token(
            token,
            f"{DISCORD_API_BASE}/users/@me",
            method="GET",
            timeout=15,
            ctx="reading premium status",
            use_proxy=use_proxy,
        )
        if status != SEND_OK or not isinstance(data, dict):
            self._log.debug(
                "[user-send] premium status unresolved (%s); assuming Nitro", status
            )
            return True

        has_nitro = int(data.get("premium_type") or 0) in _NITRO_PREMIUM_TYPES
        self._nitro_by_token[token] = has_nitro
        self._log.debug(
            "[user-send] token %s premium_type=%s nitro=%s",
            _token_log_id(token),
            data.get("premium_type"),
            has_nitro,
        )
        return has_nitro

    def _usable_emoji_ids(self, guild_id) -> set:
        """Emoji ids a plain member of ``guild_id`` may use."""
        if not guild_id:
            return set()
        try:
            return self._db.get_cloned_emoji_ids(int(guild_id))
        except Exception:
            self._log.debug("[user-send] emoji lookup failed", exc_info=True)
            return set()

    async def _tls_session(self, token: str, *, use_proxy: bool = USE_PROXY):
        """The per-token curl_cffi session. Overridden in tests."""
        return await get_tls_session(token, use_proxy=use_proxy)

    async def _request_with_token(
        self,
        token: str,
        url: str,
        *,
        json_body: Optional[dict] = None,
        mime_factory: Optional[Callable[[], "CurlMime"]] = None,
        timeout: int = 30,
        ctx: str = "",
        extra_headers: Optional[dict] = None,
        use_proxy: bool = USE_PROXY,
        method: str = "POST",
        not_found_status: str = SEND_UNDELIVERABLE,
        referer: Optional[str] = None,
    ) -> tuple[str, Optional[dict]]:
        """Call the API as one account, with rate-limit gating and retries.

        ``not_found_status`` lets a caller separate 404 from 403: a delete whose target
        is already gone is done, while one that is forbidden is not. Sends leave it at
        SEND_UNDELIVERABLE, the same status a 403 gets.
        """
        r429 = 0
        rnet = 0
        # Dev mode only: None otherwise.
        capture = _capture_for(token)
        async with self._token_lock(token):
            while True:
                await self._await_cooldown(token)
                proxy = (
                    get_proxy_pool().current(token)
                    if resolve_use_proxy(token, use_proxy)
                    else None
                )
                try:
                    session = await self._tls_session(token, use_proxy=use_proxy)
                    proxy = _leased_proxy(token, use_proxy)
                    if not await note_token_proxy(token, proxy):
                        # never a fallback zone for a proxied token: unavailable for this send
                        raise NoProxyAvailable("exit timezone lookup failed for the token's proxy")
                    headers = self._build_headers(token, referer)
                    if extra_headers:
                        headers = {**headers, **extra_headers}

                    if mime_factory is not None:
                        kwargs = {"multipart": mime_factory()}
                    elif json_body is not None:
                        kwargs = {"json": json_body}
                    else:

                        kwargs = {}
                    kwargs.update(headers=headers, timeout=timeout, proxy=proxy)

                    rid = _capture_request(capture, method, url, headers, kwargs)
                    try:
                        if method == "POST":
                            resp = await session.post(url, **kwargs)
                        else:
                            resp = await session.request(method, url, **kwargs)
                    except Exception as e:
                        _capture_failed(capture, rid, e)
                        raise

                    status = resp.status_code
                    _capture_response(capture, rid, status)

                    if status in (200, 201, 204):
                        if proxy:
                            get_proxy_pool().report_success(proxy)
                        try:
                            data = resp.json()
                        except Exception:
                            data = None
                        return SEND_OK, data

                    if status == 429:
                        retry_after = self._retry_after(resp)
                        wait = min(max(0.0, retry_after), 60.0)

                        self._token_cooldown[token] = time.monotonic() + wait
                        r429 += 1
                        if r429 > MAX_429_RETRIES:
                            self._log.warning(
                                "[user-send] Still rate limited %s after %d retries",
                                ctx,
                                MAX_429_RETRIES,
                            )
                            return SEND_RATE_LIMITED, None
                        await asyncio.sleep(wait)
                        continue

                    if status == 401:

                        self._log.debug("[user-send] token revoked (HTTP 401) %s", ctx)
                        await close_tls_session(token, reason="revoked-401")
                        return SEND_DEAD, None

                    if status == 404:
                        self._log.debug(
                            "[user-send] target does not exist (HTTP 404) %s", ctx
                        )
                        return not_found_status, None

                    if status == 403:

                        self._log.debug(
                            "[user-send] token can't deliver (HTTP 403) %s", ctx
                        )
                        return SEND_UNDELIVERABLE, None

                    if 500 <= status < 600:
                        rnet += 1
                        if rnet > MAX_NET_RETRIES:
                            self._log.warning(
                                "[user-send] Discord HTTP %s %s; giving up after %d retries",
                                status,
                                ctx,
                                MAX_NET_RETRIES,
                            )
                            return SEND_TRANSIENT, None
                        await asyncio.sleep(min(2.0 * rnet, 10.0))
                        continue

                    body = self._safe_text(resp)
                    self._log.warning(
                        "[user-send] Discord returned HTTP %s %s: %s",
                        status,
                        ctx,
                        body[:300],
                    )
                    return SEND_UNDELIVERABLE, None
                except NoProxyAvailable:
                    # Token unavailable for this send, never dead: the caller moves on
                    # to the next token, then the bot or webhook. With no proxies at
                    # all this is the one disabled notice, not a line per token.
                    warn_no_proxy(self._log, _token_log_id(token), ctx, pool=get_proxy_pool())
                    return SEND_NO_TOKENS, None
                except CurlRequestException as e:
                    rnet += 1
                    self._log.warning(
                        "[user-send] Network error %s (attempt %d): %s", ctx, rnet, e
                    )
                    if proxy:

                        await get_proxy_pool().report_failure(token)
                    if rnet > MAX_NET_RETRIES:
                        return SEND_TRANSIENT, None
                    await asyncio.sleep(min(2.0 * rnet, 10.0))
                    continue

    async def _pace_channel(
        self,
        chan: int,
        min_delay,
        max_delay,
        *,
        typing: bool = False,
        token: Optional[str] = None,
        use_proxy: bool = USE_PROXY,
    ) -> None:
        """Wait a message's send-delay before it goes out."""
        lo = max(0.0, float(min_delay or 0.0))
        hi = max(lo, float(max_delay or 0.0))
        do_type = bool(typing and token)
        if hi <= 0 and not do_type:
            return

        delay = random.uniform(lo, min(hi, 30.0)) if hi > 0 else 0.0
        if do_type:
            await self._type_for(chan, token, delay, use_proxy=use_proxy)
        elif delay > 0:
            await asyncio.sleep(delay)

    async def _type_for(
        self, chan: int, token: str, duration: float, *, use_proxy: bool = USE_PROXY
    ) -> None:
        """Show the typing indicator in ``chan`` for ``duration`` seconds."""
        headers = self._build_headers(token)
        url = f"{DISCORD_API_BASE}/channels/{chan}/typing"
        # Dev mode only: None otherwise.
        capture = _capture_for(token)

        async def _fire():
            self._token_last_seen[token] = time.monotonic()
            try:
                session = await self._tls_session(token, use_proxy=use_proxy)
                proxy = _leased_proxy(token, use_proxy)
                rid = _capture_request(capture, "POST", url, headers, {})
                try:
                    resp = await session.post(url, headers=headers, timeout=10, proxy=proxy)
                except Exception as e:
                    _capture_failed(capture, rid, e)
                    raise
                _capture_response(capture, rid, getattr(resp, "status_code", 0))
            except Exception:
                pass

        await _fire()
        remaining = max(0.0, float(duration))
        while remaining > 0:
            step = min(remaining, 8.0)
            await asyncio.sleep(step)
            remaining -= step
            if remaining > 0:
                await _fire()

    async def _request_upload_slots(
        self, token: str, channel_id: int, files: list, *, use_proxy: bool, referer: str
    ) -> Optional[list]:
        """Ask Discord where to put each file.

        Step one of the client's upload flow: it declares the files and gets
        back a signed URL per file. ``id`` here is the client's own counter for
        matching the answers up, not the index the message will use.
        """
        body = {
            "files": [
                {
                    "filename": fn,
                    "file_size": len(data),
                    "id": str(i),
                    "is_clip": False,
                    "original_content_type": ct or "application/octet-stream",
                }
                for i, (fn, data, ct) in enumerate(files)
            ]
        }
        status, payload = await self._request_with_token(
            token,
            f"{DISCORD_API_BASE}/channels/{channel_id}/attachments",
            json_body=body,
            timeout=30,
            ctx=f"reserving {len(files)} upload(s) in channel {channel_id}",
            use_proxy=use_proxy,
            referer=referer,
        )
        if status != SEND_OK or not isinstance(payload, dict):
            return None
        slots = payload.get("attachments")
        if not isinstance(slots, list) or len(slots) != len(files):
            return None
        return slots

    async def _put_upload(
        self,
        token: str,
        upload_url: str,
        data: bytes,
        content_type: str,
        *,
        use_proxy: bool,
    ) -> bool:
        """Step two: the bytes go straight to the signed URL, not to Discord.

        No Discord headers here: the URL carries its own authorisation, and
        sending a token to storage would be handing it to a third party.
        """
        try:
            session = await self._tls_session(token, use_proxy=use_proxy)
            proxy = _leased_proxy(token, use_proxy)
            resp = await session.request(
                "PUT",
                upload_url,
                data=data,
                headers={"Content-Type": content_type or "application/octet-stream"},
                timeout=120,
                proxy=proxy,
            )
            return 200 <= resp.status_code < 300
        except Exception as e:
            self._log.warning("[user-send] upload PUT failed: %s", e)
            return False

    async def _upload_files(
        self, token: str, channel_id: int, files: list, *, use_proxy: bool, referer: str
    ) -> Optional[list]:
        """Run the client's upload flow, returning the message's attachments.

        None means it did not complete, and the caller falls back to posting
        the files inline.
        """
        slots = await self._request_upload_slots(
            token, channel_id, files, use_proxy=use_proxy, referer=referer
        )
        if not slots:
            return None

        out = []
        for i, ((filename, data, ctype), slot) in enumerate(zip(files, slots)):
            if not isinstance(slot, dict):
                return None
            upload_url = slot.get("upload_url")

            uploaded = slot.get("upload_filename")
            if not upload_url or not uploaded:
                return None
            if not await self._put_upload(
                token, upload_url, data, ctype, use_proxy=use_proxy
            ):
                return None
            out.append(
                {
                    "id": str(i),
                    "filename": filename,
                    "uploaded_filename": uploaded,
                    "original_content_type": ctype or "application/octet-stream",
                }
            )
        return out

    async def _send_with_token(
        self,
        token: str,
        channel_id: int,
        text: str,
        attachments: list,
        *,
        sticker_ids: Optional[list] = None,
        use_proxy: bool = USE_PROXY,
        reply_to: Optional[dict] = None,
        guild_id=None,
    ) -> str:
        """Post a message as one account. Returns a ``SEND_*`` status."""
        session = self._session_provider()
        files, uploaded_urls = await self._prepare_files(session, attachments)
        stkr_ids = [str(s) for s in (sticker_ids or []) if s]
        body_text = text
        for a in attachments:
            url = a.get("url")
            if url and url in uploaded_urls and url in body_text:
                body_text = body_text.replace(url, "").strip()

        if body_text and CUSTOM_EMOJI_RE.search(body_text):
            if not await self._token_has_nitro(token, use_proxy=use_proxy):
                cleaned = strip_unusable_emoji(
                    body_text, self._usable_emoji_ids(guild_id)
                )

                if cleaned or files or stkr_ids:
                    body_text = cleaned

        if len(body_text) > MAX_CONTENT_LEN:
            body_text = body_text[: MAX_CONTENT_LEN - 1] + "…"

        if not body_text and not files and not stkr_ids:
            return SEND_UNSUPPORTED

        url = f"{DISCORD_API_BASE}/channels/{channel_id}/messages"
        ctx = f"posting to channel {channel_id}"

        extra = {"X-Context-Properties": _CHAT_INPUT_CONTEXT}

        reply_bits = _reply_bits(reply_to)
        referer = channel_referer(channel_id, guild_id)

        uploaded = None
        if files:
            uploaded = await self._upload_files(
                token, channel_id, files, use_proxy=use_proxy, referer=referer
            )
            if uploaded is None:
                self._log.debug(
                    "[user-send] upload flow unavailable %s; posting inline", ctx
                )

        if files and uploaded is None:
            status, data = await self._request_with_token(
                token,
                url,
                mime_factory=lambda: self._build_multipart(
                    body_text, files, stkr_ids, reply_bits=reply_bits
                ),
                timeout=60,
                ctx=ctx,
                extra_headers=extra,
                use_proxy=use_proxy,
                referer=referer,
            )
        else:
            extra_fields = dict(reply_bits)
            if stkr_ids:
                extra_fields["sticker_ids"] = stkr_ids
            if uploaded:
                extra_fields["attachments"] = uploaded

            status, data = await self._request_with_token(
                token,
                url,
                json_body=message_payload(body_text, extra_fields),
                timeout=30,
                ctx=ctx,
                extra_headers=extra,
                use_proxy=use_proxy,
                referer=referer,
            )

            if status == SEND_UNDELIVERABLE and reply_bits:

                self._log.debug(
                    "[user-send] reply rejected %s; resending without the reference",
                    ctx,
                )
                retry_fields = {"sticker_ids": stkr_ids} if stkr_ids else None
                status, data = await self._request_with_token(
                    token,
                    url,
                    json_body=message_payload(body_text, retry_fields),
                    timeout=30,
                    ctx=ctx,
                    extra_headers=extra,
                    use_proxy=use_proxy,
                    referer=referer,
                )

        cloned_message_id = None
        if status == SEND_OK and isinstance(data, dict):
            try:
                cloned_message_id = int(data.get("id") or 0) or None
            except (TypeError, ValueError):
                cloned_message_id = None
        return status, cloned_message_id

    async def _create_thread_with_token(
        self,
        token: str,
        forum_channel_id: int,
        thread_name: str,
        text: str,
        attachments: list,
        *,
        sticker_ids: Optional[list] = None,
        applied_tag_ids: Optional[list] = None,
        auto_archive_duration: int = 60,
        use_proxy: bool = USE_PROXY,
    ) -> Optional[int]:
        """POST a forum thread + starter message as one account."""
        session = self._session_provider()
        files, uploaded_urls = await self._prepare_files(session, attachments)
        stkr_ids = [str(s) for s in (sticker_ids or []) if s]

        body_text = text
        for a in attachments:
            url = a.get("url")
            if url and url in uploaded_urls and url in body_text:
                body_text = body_text.replace(url, "").strip()

        if len(body_text) > MAX_CONTENT_LEN:
            body_text = body_text[: MAX_CONTENT_LEN - 1] + "…"

        if not body_text and not files and not stkr_ids:
            return None

        message: dict = {"content": body_text}
        if stkr_ids:
            message["sticker_ids"] = stkr_ids

        thread_body: dict = {
            "name": (thread_name or "thread")[:100],
            "auto_archive_duration": int(auto_archive_duration or 60),
        }

        if applied_tag_ids:
            thread_body["applied_tags"] = [str(t) for t in applied_tag_ids]
        thread_body["message"] = message

        url = (
            f"{DISCORD_API_BASE}/channels/{forum_channel_id}"
            "/threads?use_nested_fields=true"
        )
        ctx = f"creating forum thread in {forum_channel_id}"

        if files:
            status, data = await self._request_with_token(
                token,
                url,
                mime_factory=lambda: self._build_forum_multipart(thread_body, files),
                timeout=60,
                ctx=ctx,
                use_proxy=use_proxy,
            )
        else:
            status, data = await self._request_with_token(
                token,
                url,
                json_body=thread_body,
                timeout=30,
                ctx=ctx,
                use_proxy=use_proxy,
            )

        if status == SEND_OK:
            try:
                return int((data or {}).get("id"))
            except Exception:
                self._log.warning(
                    "[user-send] Forum thread created in %s but response had no "
                    "usable id",
                    forum_channel_id,
                )
        return None

    async def _create_text_thread_with_token(
        self,
        token: str,
        parent_channel_id: int,
        thread_name: str,
        *,
        starter_message_id: Optional[int] = None,
        auto_archive_duration: int = 60,
        use_proxy: bool = USE_PROXY,
    ) -> Optional[int]:
        """Create a text-channel thread as one account."""
        body: dict = {
            "name": (thread_name or "thread")[:100],
            "auto_archive_duration": int(auto_archive_duration or 60),
        }
        if starter_message_id:
            url = (
                f"{DISCORD_API_BASE}/channels/{parent_channel_id}"
                f"/messages/{int(starter_message_id)}/threads"
            )
        else:
            url = f"{DISCORD_API_BASE}/channels/{parent_channel_id}/threads"
            body["type"] = 11

            body["location"] = "Plus Button"

        status, data = await self._request_with_token(
            token,
            url,
            json_body=body,
            timeout=30,
            ctx=f"creating text thread in {parent_channel_id}",
            use_proxy=use_proxy,
        )

        if status == SEND_OK:
            try:
                return int((data or {}).get("id"))
            except Exception:
                self._log.warning(
                    "[user-send] Text thread created in %s but response had no "
                    "usable id",
                    parent_channel_id,
                )
        return None

    async def _prepare_files(self, session: aiohttp.ClientSession, attachments: list):
        """Download attachments and return (files, uploaded_urls)."""
        files: list = []
        uploaded_urls: set = set()

        for a in attachments:
            url = a.get("url")
            if not url:
                continue
            size = a.get("size")
            try:
                if size and int(size) > MAX_UPLOAD_BYTES:
                    continue
            except Exception:
                pass

            try:
                async with session.get(url, timeout=60) as resp:
                    if resp.status != 200:
                        continue
                    data = await resp.read()
                    if len(data) > MAX_UPLOAD_BYTES:
                        continue
                    ctype = (
                        a.get("content_type")
                        or resp.headers.get("Content-Type")
                        or "application/octet-stream"
                    )
            except Exception:
                self._log.debug(
                    "[user-send] Failed to download attachment %s", url, exc_info=True
                )
                continue

            filename = a.get("filename") or self._basename(url) or "file.bin"
            files.append((filename, data, ctype))
            uploaded_urls.add(url)

        return files, uploaded_urls

    def _build_multipart(
        self,
        content: str,
        files: list,
        sticker_ids: Optional[list] = None,
        *,
        reply_bits: Optional[dict] = None,
    ) -> "CurlMime":
        extra = dict(reply_bits or {})
        extra["attachments"] = [
            {"id": i, "filename": fn} for i, (fn, _data, _ct) in enumerate(files)
        ]
        if sticker_ids:
            extra["sticker_ids"] = [str(s) for s in sticker_ids]
        payload = message_payload(content, extra)
        mime = CurlMime()
        mime.addpart(
            "payload_json",
            content_type="application/json",
            data=json.dumps(payload, separators=(",", ":")).encode(),
        )
        for i, (fn, data, ct) in enumerate(files):
            mime.addpart(f"files[{i}]", content_type=ct, filename=fn, data=data)
        _note_multipart(
            mime, ["payload_json"] + [f"files[{i}]" for i in range(len(files))], payload
        )
        return mime

    def _build_forum_multipart(self, thread_body: dict, files: list) -> "CurlMime":
        """Multipart body for creating a forum thread with file attachments."""
        body = dict(thread_body)
        message = dict(body.get("message") or {})
        message["attachments"] = [
            {"id": i, "filename": fn} for i, (fn, _data, _ct) in enumerate(files)
        ]
        body["message"] = message
        mime = CurlMime()
        mime.addpart(
            "payload_json",
            content_type="application/json",
            data=json.dumps(body, separators=(",", ":")).encode(),
        )
        for i, (fn, data, ct) in enumerate(files):
            mime.addpart(f"files[{i}]", content_type=ct, filename=fn, data=data)
        _note_multipart(
            mime, ["payload_json"] + [f"files[{i}]" for i in range(len(files))], body
        )
        return mime

    def _compose_text(self, content: Optional[str], embeds: Optional[list]) -> str:
        text = (content or "").strip()
        for e in embeds or []:
            flat = self._flatten_embed(e)
            if flat:
                text = f"{text}\n{flat}".strip() if text else flat
        return text

    @staticmethod
    def _flatten_embed(e) -> str:
        """Render a (py-cord) Embed object down to plain text/links."""
        parts: list[str] = []

        author = getattr(e, "author", None)
        if author is not None and getattr(author, "name", None):
            parts.append(str(author.name))

        title = getattr(e, "title", None)
        if title:
            parts.append(f"**{title}**")

        e_url = getattr(e, "url", None)
        if e_url:
            parts.append(str(e_url))

        desc = getattr(e, "description", None)
        if desc:
            parts.append(str(desc))

        for f in getattr(e, "fields", []) or []:
            name = getattr(f, "name", "") or ""
            value = getattr(f, "value", "") or ""
            joined = f"{name}\n{value}".strip()
            if joined:
                parts.append(joined)

        image = getattr(e, "image", None)
        if image is not None and getattr(image, "url", None):
            parts.append(str(image.url))

        thumb = getattr(e, "thumbnail", None)
        if thumb is not None and getattr(thumb, "url", None):
            parts.append(str(thumb.url))

        footer = getattr(e, "footer", None)
        if footer is not None and getattr(footer, "text", None):
            parts.append(str(footer.text))

        return "\n".join(p for p in parts if p)

    @staticmethod
    def _basename(url: str) -> str:
        try:
            path = url.split("?", 1)[0]
            return path.rsplit("/", 1)[-1]
        except Exception:
            return ""

    @staticmethod
    def _retry_after(resp) -> float:
        try:
            data = resp.json()
            return float(data.get("retry_after", 1.0))
        except Exception:
            hdr = resp.headers.get("Retry-After")
            try:
                return float(hdr) if hdr else 1.0
            except Exception:
                return 1.0

    @staticmethod
    def _safe_text(resp) -> str:
        try:
            return resp.text
        except Exception:
            return ""

    def _build_headers(self, token: str, referer: str | None = None) -> dict:
        """Realistic Discord desktop-client headers, unique & stable per token.

        While the token's pool session has its tab focused the super properties
        say "focused" and carry its client_heartbeat_session_id.
        """

        return {
            **build_headers(
                token, referer=referer, heartbeat_session_id=self._heartbeat_session_id(token)
            ),
            **SUPPRESSED_PROFILE_HEADERS,
        }

    def _heartbeat_session_id(self, token: str) -> Optional[str]:
        """The pool's focused heartbeat session id for ``token``, or None."""
        lookup = getattr(self._pool, "heartbeat_session_id", None) if self._pool else None
        if not callable(lookup):
            return None
        try:
            hb = lookup(token)
        except Exception:
            self._log.debug("[user-send] Pool heartbeat_session_id failed", exc_info=True)
            return None
        return hb if isinstance(hb, str) and hb else None
