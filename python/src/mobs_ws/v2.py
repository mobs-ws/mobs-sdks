"""Client for the MOBS ``/v2/ws`` WebSocket (protocol 2), the default client from 0.23.0.

``MobsClient`` connects to ``wss://mobs.ws/v2/ws`` with ``Authorization: Bearer <key>``, subscribes with
stations, products or rules, keeps the subscription across reconnects, resumes from the highest event ``seq``
(a replay, or the server's fallback snapshots when the replay buffer no longer reaches back), and sends an
application heartbeat (``{"op":"ping"}``) while connected.

The legacy ``/v1/ws/metar`` socket is ``mobs_ws.MetarClient``. This module never opens it: a key that can only
use the legacy socket gets a ``MobsRefusedError`` whose ``is_legacy_key`` is true and whose message names
``MetarClient`` (``mobs-ws --v1``), and the caller decides.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import random
import re
import time
import urllib.parse
from collections import deque
from collections.abc import Callable, Iterable
from datetime import date, timedelta
from typing import Any

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidHandshake, InvalidStatus

from mobs_ws._version import __version__
from mobs_ws.client import (
    merge_cli,
    merge_datis,
    merge_early,
    merge_forecast,
    merge_hf,
    newer_than,
    drop_early_for,
    refusal_info,
    resolve_token,
    retry_wait,
)

log = logging.getLogger("mobs_ws")


class _RedactKey(logging.Filter):
    """``websockets`` logs the handshake headers at DEBUG level: the ``Authorization`` value never reaches a log."""

    def filter(self, record: logging.LogRecord) -> bool:
        args = record.args
        if isinstance(args, tuple) and any(isinstance(a, str) and "bearer " in a.lower() for a in args):
            record.args = tuple("Bearer [redacted]" if isinstance(a, str) and "bearer " in a.lower() else a
                                for a in args)
        elif isinstance(record.msg, str) and "bearer " in record.msg.lower():
            record.msg = re.sub(r"(?i)bearer\s+\S+", "Bearer [redacted]", record.msg)
        return True


wire_log = logging.getLogger("mobs_ws.wire")  # the websockets library's own messages for MobsClient sockets
wire_log.addFilter(_RedactKey())

DEFAULT_V2_URL = "wss://mobs.ws/v2/ws"
LEGACY_WS_PATH = "/v1/ws/metar"
PROTOCOL = 2
V2_PRODUCTS = ("metar", "hf", "datis", "cli", "dsm", "forecast", "direct")
STATION_GROUPS = ("us", "all")
MAX_RULES_PER_MESSAGE = 32
MAX_STATIONS_PER_MESSAGE = 200
HEARTBEAT_S = 20.0  # application ping ({"op":"ping"}) every 20 s while connected
HEARTBEAT_TIMEOUT_S = 15.0  # no pong and no frame at all for 15 s closes and reconnects (frames still arriving: wait)
V2_BACKOFF_START_S = 1.0
V2_BACKOFF_CAP_S = 60.0
HEALTHY_OPEN_S = 10.0  # a socket that stayed up this long after hello resets the backoff
COOLDOWN_4429_S = 15.0
MESSAGES_PER_MIN = 600  # the server's client message limit (hello limits.messages_per_min); the client stays under it
MAX_FRAME_BYTES = 2**24
OPEN_TIMEOUT_S = 15.0
CLOSE_TIMEOUT_S = 5.0
MAX_RESTORE_REPAIRS = 8

CLOSE_IDLE = 4000
CLOSE_MAX_AGE = 4008
CLOSE_ACCESS_ENDED = 4403  # access ended: never retried
CLOSE_RATE_LIMITED = 4429  # over 600 messages per minute: wait at least 15 s

PLAN_ERRORS = frozenset({"websocket_not_in_plan", "plan_required"})
# A handshake refused with one of these is never retried (any 401/403 is permanent; these are the codes it carries).
PERMANENT_REFUSALS = frozenset({"unauthorized", "websocket_not_in_plan", "plan_required", "access_expired",
                                "access_pending", "key_limit", "forbidden"})
USER_AGENT = f"mobs-ws/{__version__} (python)"

_ICAO = re.compile(r"[A-Za-z0-9]{4}")
_PRODUCT_NAME = re.compile(r"[a-z][a-z0-9_]{0,31}")


# ---------------------------------------------------------------- errors


class MobsRefusedError(Exception):
    """The server refused this key and retrying will not help. ``MobsClient.run_forever`` raises it.

    ``status`` is the HTTP status of a refused handshake (401, 403, 404, 410, 422 ...), ``close_code`` the close
    code of a socket the server ended (``4403``). ``code`` is the server's error code (``unauthorized``,
    ``websocket_not_in_plan``, ``plan_required``, ``access_expired``, ``access_pending``, ``key_limit``,
    ``forbidden`` ...), ``body`` the refusal body (or the ``error`` frame sent before ``4403``). ``message`` is the
    server's text, except for a grandfathered Sandbox key (``is_legacy_key``): then it names ``MetarClient`` and
    ``mobs-ws --v1`` first and quotes the server's text after (``body["message"]`` keeps it as sent)."""

    def __init__(self, message: str, *, status: int | None = None, close_code: int | None = None,
                 code: str | None = None, body: dict | None = None, retry_after_s: float | None = None) -> None:
        super().__init__(message)
        self.message = message
        self.status = status
        self.close_code = close_code
        self.code = code
        self.body = dict(body) if isinstance(body, dict) else {}
        self.retry_after_s = retry_after_s

    @property
    def plan(self) -> str | None:
        value = self.body.get("plan")
        return value if isinstance(value, str) else None

    @property
    def legacy_ws(self) -> str | None:
        """``"/v1/ws/metar"`` when the server says this key uses the legacy socket (a grandfathered Sandbox key)."""
        value = self.body.get("legacy_ws")
        return value if isinstance(value, str) else None

    @property
    def upgrade_url(self) -> str | None:
        value = self.body.get("upgrade_url")
        return value if isinstance(value, str) else None

    @property
    def is_legacy_key(self) -> bool:
        return is_legacy_refusal(self.body)


class SubscriptionError(Exception):
    """An ``error`` frame answered a ``subscribe`` or ``unsubscribe`` (nothing in that message was applied).

    ``frame`` is the whole frame; ``code`` (``bad_request``, ``too_many_stations``, ``invalid_stations``,
    ``not_in_plan``, ``unavailable`` ...), ``rule``, ``stations`` and ``product`` are copied from it."""

    def __init__(self, frame: dict) -> None:
        self.frame = dict(frame)
        self.code = frame.get("code")
        self.rule = frame.get("rule")
        self.stations = frame.get("stations")
        self.product = frame.get("product")
        super().__init__(f"{self.code or 'error'}: {frame.get('message') or ''}".rstrip(": "))


def is_legacy_refusal(value: Any) -> bool:
    """True when a refusal says the key is a grandfathered Sandbox key that only has ``/v1/ws/metar``.

    Takes a ``MobsRefusedError``, a ``refusal_info`` dict (``{"status", "code", "body", ...}``), a refusal body or
    an ``error`` frame. Trial is refused with the same code (``websocket_not_in_plan``) but its body names the
    snapshot files instead; only the Sandbox body carries ``legacy_ws``."""
    if isinstance(value, MobsRefusedError):
        value = value.body
    if not isinstance(value, dict):
        return False
    body = value.get("body") if isinstance(value.get("body"), dict) else value
    if isinstance(body.get("legacy_ws"), str):
        return True
    code = body.get("error", body.get("code"))
    return code == "websocket_not_in_plan" and body.get("plan") == "sandbox"


LEGACY_KEY_ADVICE = "Use mobs_ws.MetarClient (command line: mobs-ws --v1)."


def _legacy_key_message(body: dict, server_message: Any) -> str:
    """The ``MobsRefusedError`` text for a grandfathered Sandbox key: it names the v1 client, then quotes the
    server's own text (also kept in ``body["message"]``)."""
    path = body.get("legacy_ws") if isinstance(body.get("legacy_ws"), str) else LEGACY_WS_PATH
    text = f"This is a grandfathered Sandbox key: it only has the legacy WebSocket at {path}. {LEGACY_KEY_ADVICE}"
    if isinstance(server_message, str) and server_message.strip():
        text += f" Server: {server_message.strip()}"
    return text


def _refusal_error(refusal: dict) -> MobsRefusedError:
    status = refusal.get("status")
    body = refusal.get("body") or {}
    code = refusal.get("code") or (f"http_{status}" if status else None)
    message = refusal.get("message")
    if is_legacy_refusal(body):
        message = _legacy_key_message(body, message)
    elif status == 404 and not message:
        message = ("this server has no /v2/ws (404). A key that only has the legacy socket uses MetarClient "
                   "(mobs-ws --v1)")
    elif status == 410 and not message:
        message = "this route is retired (410)"
    return MobsRefusedError(message or f"handshake refused with HTTP {status}", status=status, code=code, body=body,
                            retry_after_s=refusal.get("retry_after_s"))


# ---------------------------------------------------------------- request shapes


def normalize_stations(stations: Any) -> str | list[str]:
    """``"us"``, ``"all"``, or a list of 4-character ICAO codes (upper case, de-duplicated, in order).

    A single code (``"KNYC"``) or a comma string (``"KNYC,KLGA"``) becomes a list. Raises ValueError."""
    if isinstance(stations, str):
        text = stations.strip()
        if text.lower() in STATION_GROUPS:
            return text.lower()
        parts = [part.strip() for part in text.split(",") if part.strip()]
    elif isinstance(stations, Iterable) and not isinstance(stations, (bytes, dict)):
        parts = list(stations)
    else:
        raise ValueError('stations must be "us", "all" or a list of 4-character ICAO codes')
    codes: list[str] = []
    for code in parts:
        if not isinstance(code, str) or not _ICAO.fullmatch(code.strip()):
            raise ValueError('stations must be "us", "all" or a list of 4-character ICAO codes')
        code = code.strip().upper()
        if code not in codes:
            codes.append(code)
    if not codes:
        raise ValueError("stations must not be empty")
    return codes


def normalize_products(products: Any) -> str | list[str]:
    """``"all"`` or a list of product names (``metar``, ``hf``, ``datis``, ``cli``, ``dsm``, ``forecast``,
    ``direct``). A single name or a comma string becomes a list. Names the server adds later pass through."""
    if isinstance(products, str):
        text = products.strip().lower()
        if text == "all":
            return "all"
        parts = [part.strip() for part in text.split(",") if part.strip()]
    elif isinstance(products, Iterable) and not isinstance(products, (bytes, dict)):
        parts = list(products)
    else:
        raise ValueError('products must be "all" or a list of product names')
    names: list[str] = []
    for name in parts:
        if not isinstance(name, str) or not _PRODUCT_NAME.fullmatch(name.strip().lower()):
            raise ValueError('products must be "all" or a list of product names')
        name = name.strip().lower()
        if name not in names:
            names.append(name)
    if not names:
        raise ValueError("products must not be empty")
    return names


def normalize_rule(rule: Any) -> dict:
    """One ``{"stations": ..., "products": ...}`` rule, checked. Raises ValueError."""
    if not isinstance(rule, dict) or "stations" not in rule or "products" not in rule:
        raise ValueError('each rule is {"stations": ..., "products": ...}')
    unknown = [key for key in rule if key not in ("stations", "products")]
    if unknown:
        raise ValueError(f"unknown rule keys: {', '.join(map(str, unknown))}")
    return {"stations": normalize_stations(rule["stations"]), "products": normalize_products(rule["products"])}


def chunk_rules(rules: list[dict], max_rules: int = MAX_RULES_PER_MESSAGE,
                max_stations: int = MAX_STATIONS_PER_MESSAGE) -> list[list[dict]]:
    """Split rules into messages the server accepts: at most ``max_rules`` rules and ``max_stations`` listed
    stations per message (a longer station list is split across rules)."""
    max_rules = max(1, int(max_rules))
    pieces: list[dict] = []
    for rule in rules:
        stations = rule["stations"]
        if isinstance(stations, list) and len(stations) > max_stations:
            for start in range(0, len(stations), max_stations):
                pieces.append({"stations": stations[start:start + max_stations], "products": rule["products"]})
        else:
            pieces.append(rule)
    chunks: list[list[dict]] = []
    current: list[dict] = []
    listed = 0
    for piece in pieces:
        count = len(piece["stations"]) if isinstance(piece["stations"], list) else 0
        if current and (len(current) >= max_rules or listed + count > max_stations):
            chunks.append(current)
            current, listed = [], 0
        current.append(piece)
        listed += count
    if current:
        chunks.append(current)
    return chunks


def _codes(value: Any) -> list[str]:
    if not isinstance(value, list):
        return []
    return [code.upper() for code in value if isinstance(code, str) and _ICAO.fullmatch(code)]


def restore_rules(active: dict | None) -> tuple[list[dict], list[dict]]:
    """The subscribe rules (and the unsubscribe rules for group exclusions) that rebuild a server ``active`` view.

    ``active`` is the ``active`` object of the last ``subscribed``/``unsubscribed`` frame or ``plan_changed`` /
    ``subscription_trimmed`` notice. Group rules come first, then station lists; products that share the same
    stations share one rule."""
    specs: dict[Any, list[str]] = {}
    exclusions: dict[tuple[str, ...], list[str]] = {}

    def add(key: Any, product: str) -> None:
        products = specs.setdefault(key, [])
        if product not in products:
            products.append(product)

    for product, view in (active or {}).items():
        if not isinstance(product, str) or not isinstance(view, dict):
            continue
        stations = view.get("stations")
        if stations in STATION_GROUPS:
            add(stations, product)
            extra = _codes(view.get("extra"))
            if extra:
                add(tuple(extra), product)
            excluded = _codes(view.get("excluded"))
            if excluded:
                exclusions.setdefault(tuple(excluded), []).append(product)
        else:
            listed = _codes(stations)
            if listed:
                add(tuple(listed), product)
    rules = [{"stations": key if isinstance(key, str) else list(key), "products": products}
             for key, products in specs.items()]
    rules.sort(key=lambda rule: 0 if isinstance(rule["stations"], str) else 1)
    unsubscribes = [{"stations": list(key), "products": products} for key, products in exclusions.items()]
    return rules, unsubscribes


def _safe_url(url: str) -> str:
    """The URL without its query string (a ``token=`` there is never logged)."""
    parts = urllib.parse.urlsplit(url)
    return urllib.parse.urlunsplit((parts.scheme, parts.netloc, parts.path, "", ""))


def _is_seq(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


# ---------------------------------------------------------------- client internals


class _Op:
    __slots__ = ("op", "body", "id", "kind", "future", "resume", "repairs", "suppress")

    def __init__(self, op: str, body: dict, op_id: Any, kind: str = "user", future: asyncio.Future | None = None) -> None:
        self.op = op
        self.body = body
        self.id = op_id
        self.kind = kind  # "user", "restore" (rebuild after a reconnect) or "exclude" (group exclusions)
        self.future = future
        self.resume = False
        self.repairs = 0
        self.suppress: dict[str, set[str]] = {}


class _Socket:
    def __init__(self) -> None:
        self.hello: dict | None = None
        self.hello_seq: int | None = None
        self.hello_at: float | None = None
        self.first_ack = False
        self.gate: Any = None
        self.inflight: dict[Any, _Op] = {}
        self.suppress: dict[str, set[str]] = {}
        self.pending_cursor: tuple[tuple[str, int], Any] | None = None
        self.restore_left = 0
        self.wake = asyncio.Event()
        self.access_error: dict | None = None
        self.heartbeat_failed = False
        self.heartbeat_id: str | None = None  # the heartbeat ping waiting for its answer on this socket
        self.last_frame_at = time.monotonic()  # when this socket last received a frame (any frame)


class _Outcome:
    def __init__(self) -> None:
        self.hello_at: float | None = None
        self.ended_at: float = 0.0
        self.close_code: int | None = None
        self.close_reason: str | None = None
        self.refusal: dict | None = None
        self.error: BaseException | None = None
        self.access_error: dict | None = None
        self.heartbeat_failed = False


class _Budget:
    """At most ``limit`` client messages in any 60 s (the server closes with 4429 above its limit)."""

    def __init__(self, limit: int) -> None:
        self.limit = max(1, limit)
        self.sent: deque[float] = deque()

    async def take(self) -> None:
        while True:
            now = time.monotonic()
            while self.sent and now - self.sent[0] >= 60.0:
                self.sent.popleft()
            if len(self.sent) < self.limit:
                self.sent.append(now)
                return
            await asyncio.sleep(60.0 - (now - self.sent[0]) + 0.01)


# ---------------------------------------------------------------- the client


class MobsClient:
    """The ``/v2/ws`` client. ``await client.run_forever()`` connects, subscribes and reconnects until ``stop()``.

    ``stations``/``products`` (or ``rules``) given here are the first subscribe; ``subscribe()`` and
    ``unsubscribe()`` change the subscription at any time, connected or not. The client keeps the server's
    ``active`` view and rebuilds it on every reconnect, resuming from the highest event ``seq`` it received.

    Callbacks may be plain functions or coroutines; each gets the frame as a dict:
    ``on_hello``, ``on_subscribed``, ``on_unsubscribed``, ``on_event``, ``on_snapshot``, ``on_snapshot_end``,
    ``on_notice``, ``on_error`` and ``on_frame`` (every frame, including types this version does not know).
    ``on_close`` gets ``{"code", "reason", "status", "error"}`` after each socket ends.

    ``run_forever`` raises ``MobsRefusedError`` when retrying cannot help: a 401 or 403 handshake refusal
    (``websocket_not_in_plan``, ``plan_required``, ``access_expired``, ``access_pending``, ``key_limit``,
    ``forbidden``), a ``4403`` close, a ``410``/``422``, or a ``404`` from a server that never answered
    ``hello`` (no ``/v2/ws`` there). Everything else is retried with a capped, jittered backoff that honors
    ``Retry-After`` and the 15-second cooldown after ``4429``."""

    def __init__(
        self,
        stations: Any = None,
        products: Any = None,
        *,
        rules: list[dict] | None = None,
        token: str | None = None,
        url: str = DEFAULT_V2_URL,
        snapshot: bool = True,
        resume: bool = True,
        resume_from: tuple[str, int] | None = None,
        keep_latest: bool = True,
        heartbeat_s: float = HEARTBEAT_S,
        heartbeat_timeout_s: float = HEARTBEAT_TIMEOUT_S,
        max_backoff_s: float = V2_BACKOFF_CAP_S,
        on_hello: Callable[[dict], Any] | None = None,
        on_subscribed: Callable[[dict], Any] | None = None,
        on_unsubscribed: Callable[[dict], Any] | None = None,
        on_event: Callable[[dict], Any] | None = None,
        on_snapshot: Callable[[dict], Any] | None = None,
        on_snapshot_end: Callable[[dict], Any] | None = None,
        on_notice: Callable[[dict], Any] | None = None,
        on_error: Callable[[dict], Any] | None = None,
        on_frame: Callable[[dict], Any] | None = None,
        on_close: Callable[[dict], Any] | None = None,
    ) -> None:
        parts = urllib.parse.urlsplit(url)
        if parts.scheme not in ("ws", "wss") or not parts.netloc:
            raise ValueError("url must be a ws:// or wss:// URL, for example wss://mobs.ws/v2/ws")
        if parts.path.rstrip("/") == LEGACY_WS_PATH:
            raise ValueError("that is the legacy /v1/ws/metar socket: use MetarClient for it, or wss://mobs.ws/v2/ws")
        self._token = resolve_token(token)
        self.url = url
        self.resume = resume
        self.keep_latest = keep_latest
        self.heartbeat_s = float(heartbeat_s)
        self.heartbeat_timeout_s = float(heartbeat_timeout_s)
        self.max_backoff_s = float(max_backoff_s)
        self.on_hello = on_hello
        self.on_subscribed = on_subscribed
        self.on_unsubscribed = on_unsubscribed
        self.on_event = on_event
        self.on_snapshot = on_snapshot
        self.on_snapshot_end = on_snapshot_end
        self.on_notice = on_notice
        self.on_error = on_error
        self.on_frame = on_frame
        self.on_close = on_close

        # What the server said.
        self.hello: dict | None = None
        self.boot_id: str | None = None
        self.plan: str | None = None
        self.station_scope: str | None = None
        self.limits: dict = {}
        self.products: list[str] = []
        self.active: dict = {}
        self.last_replay: dict | None = None
        self.replay_truncated: dict | None = None
        self.last_error: dict | None = None
        self.last_refusal: dict | None = None
        self.last_close: dict | None = None
        self.restore_dropped: list[dict] = []
        # State kept from frames (keep_latest=True): the newest record per product and key.
        self.latest: dict[str, dict] = {}
        self.late: dict[str, dict] = {}
        self.feed: list = []
        self.forecast_runs: dict[str, dict] = {}
        # Counters.
        self.connects = 0
        self.duplicates_skipped = 0
        self.heartbeat_failures = 0
        self.callback_errors = 0

        if resume_from is not None:
            boot, seq = resume_from
            if not isinstance(boot, str) or not boot or not _is_seq(seq) or seq < 0:
                raise ValueError("resume_from is (boot_id, seq) from an earlier hello and event")
            self._cursor: tuple[str, int] | None = (boot, seq)
        else:
            self._cursor = None
        self._queue: deque[_Op] = deque()
        self._ids = 0
        self._ping_ids = 0
        self._sock: _Socket | None = None
        self._ws: Any = None
        self._stop: asyncio.Event | None = None
        self._stopping = False
        self._backoff = V2_BACKOFF_START_S
        self._ever_hello = False
        self._ever_acked = False
        first = rules is not None or stations is not None or products is not None
        self._wants_snapshot = bool(snapshot) and first  # a rebuild with no resume cursor asks for snapshots again
        self._restore_plan: tuple[list[dict], list[dict]] | None = None
        self._pongs: dict[Any, asyncio.Future] = {}
        self._budget = _Budget(MESSAGES_PER_MIN - 20)

        if first:
            for op in self._build_ops("subscribe", stations, products, rules, snapshot=snapshot, op_id=None):
                self._queue.append(op)

    def __repr__(self) -> str:  # never shows the key
        return f"MobsClient(url={_safe_url(self.url)!r}, connected={self.connected})"

    # ------------------------------------------------------------ public state

    @property
    def connected(self) -> bool:
        """True while a socket is open and its ``hello`` has arrived."""
        return self._sock is not None and self._sock.hello is not None

    @property
    def cursor(self) -> tuple[str, int] | None:
        """``(boot_id, seq)``: where the next reconnect resumes (the highest event ``seq`` received; never a
        snapshot ``seq``). Persist it and pass ``resume_from=`` to resume across restarts of your process."""
        return self._cursor

    @property
    def legacy_ws(self) -> str | None:
        """``"/v1/ws/metar"`` when the last handshake refusal said this key uses the legacy socket."""
        if self.last_refusal and is_legacy_refusal(self.last_refusal):
            body = self.last_refusal.get("body") or {}
            return body.get("legacy_ws") or LEGACY_WS_PATH
        return None

    # ------------------------------------------------------------ subscribe / unsubscribe / ping

    def _new_id(self) -> str:
        self._ids += 1
        return f"sdk-{self._ids}"

    def _build_ops(self, op: str, stations: Any, products: Any, rules: list[dict] | None, *, snapshot: bool | None,
                   op_id: Any, everything: bool = False) -> list[_Op]:
        if op_id is not None and not (
                (isinstance(op_id, str) and 1 <= len(op_id) <= 64) or (_is_seq(op_id))):
            raise ValueError("id must be a string of 1 to 64 characters or an integer")
        if everything:
            if stations is not None or products is not None or rules is not None:
                raise ValueError("all=True cannot be combined with stations, products or rules")
            return [_Op(op, {"op": op, "all": True}, op_id if op_id is not None else self._new_id())]
        if rules is not None:
            if stations is not None or products is not None:
                raise ValueError("give rules=[...] or stations and products, not both")
            if not isinstance(rules, list) or not rules:
                raise ValueError("rules must be a non-empty list")
            checked = [normalize_rule(rule) for rule in rules]
        else:
            if stations is None or products is None:
                raise ValueError(f"{op} needs stations and products (or rules)")
            checked = [{"stations": normalize_stations(stations), "products": normalize_products(products)}]
        max_rules = self._max_rules()
        ops: list[_Op] = []
        for index, chunk in enumerate(chunk_rules(checked, max_rules)):
            body: dict[str, Any] = {"op": op}
            if len(chunk) == 1 and rules is None:
                body.update(chunk[0])
            else:
                body["rules"] = chunk
            if op == "subscribe" and snapshot is not None:
                body["snapshot"] = bool(snapshot)
            ops.append(_Op(op, body, op_id if (index == 0 and op_id is not None) else self._new_id()))
        return ops

    def _max_rules(self) -> int:
        value = self.limits.get("rules_per_message") if isinstance(self.limits, dict) else None
        if _is_seq(value) and 1 <= value <= MAX_RULES_PER_MESSAGE:
            return value
        return MAX_RULES_PER_MESSAGE

    async def _enqueue(self, ops: list[_Op], wait: bool, timeout: float | None) -> Any:
        loop = asyncio.get_running_loop()
        if wait:
            for op in ops:
                op.future = loop.create_future()
        self._queue.extend(ops)
        self._kick()
        if not wait:
            return ops[0].id if len(ops) == 1 else [op.id for op in ops]
        frames = await asyncio.wait_for(asyncio.gather(*(op.future for op in ops)), timeout)
        return frames[-1]

    async def subscribe(self, stations: Any = None, products: Any = None, *, rules: list[dict] | None = None,
                        snapshot: bool | None = None, id: Any = None, wait: bool = False,
                        timeout: float | None = None) -> Any:
        """Add pairs: ``stations`` (``"us"``, ``"all"`` or ICAO codes) x ``products`` (``"all"`` or names), or
        ``rules=[{"stations": ..., "products": ...}, ...]``. ``snapshot=True`` asks for the current record of each
        added pair (``snapshot`` frames, then one ``snapshot_end``).

        Queued while disconnected and sent once connected. Messages over 32 rules or 200 listed stations are split.
        Returns the request id (a list of ids when split). ``wait=True`` waits for the server's answer and returns
        the ``subscribed`` frame (the last one when split), or raises ``SubscriptionError``."""
        if snapshot:
            self._wants_snapshot = True
        ops = self._build_ops("subscribe", stations, products, rules, snapshot=snapshot, op_id=id)
        return await self._enqueue(ops, wait, timeout)

    async def unsubscribe(self, stations: Any = None, products: Any = None, *, rules: list[dict] | None = None,
                          all: bool = False, id: Any = None, wait: bool = False, timeout: float | None = None) -> Any:
        """Remove pairs (same shapes as ``subscribe``), or everything with ``all=True``. Removing a station from a
        ``"us"``/``"all"`` group excludes it from the group. ``wait=True`` returns the ``unsubscribed`` frame."""
        ops = self._build_ops("unsubscribe", stations, products, rules, snapshot=None, op_id=id, everything=all)
        return await self._enqueue(ops, wait, timeout)

    async def ping(self, timeout: float | None = 10.0) -> float:
        """Send ``{"op":"ping"}`` now and return the round trip in seconds. Raises ConnectionError when not
        connected, TimeoutError when no ``pong`` comes in ``timeout``. (The client already pings on its own.)"""
        ws, sock = self._ws, self._sock
        if ws is None or sock is None or sock.hello is None:
            raise ConnectionError("not connected")
        self._ping_ids += 1
        ping_id = f"ping-{self._ping_ids}"
        waiter = asyncio.get_running_loop().create_future()
        self._pongs[ping_id] = waiter
        started = time.monotonic()
        try:
            await self._send(ws, {"op": "ping", "id": ping_id})
            await asyncio.wait_for(waiter, timeout)
        finally:
            self._pongs.pop(ping_id, None)
        return time.monotonic() - started

    def stop(self) -> None:
        """Close the socket and make ``run_forever`` return. Pending ``wait=True`` calls raise ConnectionError."""
        self._stopping = True
        if self._stop is not None:
            self._stop.set()
        ws = self._ws
        if ws is not None:
            try:
                asyncio.get_running_loop().create_task(ws.close())
            except RuntimeError:
                pass
        self._fail_waiters(ConnectionError("client stopped"))

    # ------------------------------------------------------------ run loop

    async def run_forever(self) -> None:
        """Connect, subscribe, and reconnect until ``stop()``. Raises ``MobsRefusedError`` on a permanent refusal."""
        self._stop = asyncio.Event()
        try:
            if self._stopping:  # stop() came before this call
                return
            while not self._stop.is_set():
                outcome = await self._session()
                if self._stop.is_set():
                    return
                decision = self._next_step(outcome)
                if isinstance(decision, MobsRefusedError):
                    log.warning("mobs_ws: %s refused: %s", _safe_url(self.url), decision)
                    self._fail_waiters(decision)
                    raise decision
                log.info("mobs_ws: reconnecting to %s in %.1f s (close %s)", _safe_url(self.url), decision,
                         outcome.close_code if outcome.refusal is None else outcome.refusal.get("status"))
                try:
                    await asyncio.wait_for(self._stop.wait(), timeout=decision)
                    return
                except asyncio.TimeoutError:
                    pass
        finally:
            self._stopping = False
            self._stop = None

    def _next_step(self, outcome: _Outcome) -> float | MobsRefusedError:
        """The wait before the next attempt, or the error that ends ``run_forever``."""
        if outcome.hello_at is not None and outcome.ended_at - outcome.hello_at >= HEALTHY_OPEN_S:
            self._backoff = V2_BACKOFF_START_S
        base = self._backoff * (0.5 + 0.5 * random.random())  # 1, 2, 4 ... capped, each in [half, full]
        self._backoff = min(self._backoff * 2.0, self.max_backoff_s)
        refusal = outcome.refusal
        if refusal is not None:
            status = refusal.get("status") or 0
            if status == 404 and self._ever_hello:
                return base  # /v2/ws answered before: a rollout or a restart in progress
            if status in (408, 429) or status >= 500:
                return retry_wait(base, refusal)
            return _refusal_error(refusal)
        if outcome.close_code == CLOSE_ACCESS_ENDED:
            frame = outcome.access_error or {}
            body = {k: v for k, v in frame.items() if k not in ("type",)}
            if "code" in body and "error" not in body:
                body["error"] = body["code"]
            message = frame.get("message") or (f"access ended (4403 {outcome.close_reason})" if outcome.close_reason
                                               else "access ended (4403)")
            if is_legacy_refusal(body):  # the plan became a grandfathered Sandbox key while connected
                message = _legacy_key_message(body, frame.get("message"))
            return MobsRefusedError(message, close_code=CLOSE_ACCESS_ENDED, code=frame.get("code") or "access_ended",
                                    body=body)
        if outcome.close_code == CLOSE_RATE_LIMITED:
            return max(base, COOLDOWN_4429_S + random.random() * max(1.0, 0.25 * COOLDOWN_4429_S))
        return base

    async def _session(self) -> _Outcome:
        outcome = _Outcome()
        sock = _Socket()
        tasks: list[asyncio.Task] = []
        headers = {"Authorization": f"Bearer {self._token}"}
        try:
            async with connect(self.url, additional_headers=headers, user_agent_header=USER_AGENT,
                               max_size=MAX_FRAME_BYTES, open_timeout=OPEN_TIMEOUT_S,
                               close_timeout=CLOSE_TIMEOUT_S, logger=wire_log) as ws:
                self._ws = ws
                self._sock = sock
                self.connects += 1
                self.last_refusal = None
                tasks.append(asyncio.create_task(self._sender(ws, sock)))
                async for text in ws:
                    if self._stop is not None and self._stop.is_set():
                        break
                    sock.last_frame_at = time.monotonic()  # any frame shows the socket is alive (the heartbeat)
                    frame = _decode(text)
                    if frame is None:
                        continue
                    if frame.get("type") == "hello" and sock.hello is None:
                        outcome.hello_at = time.monotonic()
                        self._on_hello_frame(frame, sock)
                        tasks.append(asyncio.create_task(self._heartbeat(ws, sock)))
                    await self._dispatch(frame, sock)
                outcome.close_code = getattr(ws, "close_code", None)
                outcome.close_reason = getattr(ws, "close_reason", None)
        except ConnectionClosed as exc:
            frame = exc.rcvd if exc.rcvd is not None else exc.sent
            outcome.close_code = frame.code if frame is not None else 1006
            outcome.close_reason = frame.reason if frame is not None else None
        except InvalidStatus as exc:
            outcome.refusal = refusal_info(exc)
            self.last_refusal = outcome.refusal
        except (OSError, InvalidHandshake, asyncio.TimeoutError, TimeoutError) as exc:
            outcome.error = exc
        finally:
            for task in tasks:
                task.cancel()
            for task in tasks:
                try:
                    await task
                except BaseException:  # noqa: BLE001 - cancelled or failed with the socket
                    pass
            self._ws = None
            self._sock = None
            self._end_socket(sock)
        outcome.ended_at = time.monotonic()
        outcome.access_error = sock.access_error
        outcome.heartbeat_failed = sock.heartbeat_failed
        info = {"code": outcome.close_code, "reason": outcome.close_reason,
                "status": outcome.refusal.get("status") if outcome.refusal else None,
                "error": type(outcome.error).__name__ if outcome.error is not None else None}
        self.last_close = info
        if outcome.refusal is not None:
            log.info("mobs_ws: handshake refused: HTTP %s %s", info["status"], outcome.refusal.get("code") or "")
        await self._call(self.on_close, info)
        return outcome

    def _end_socket(self, sock: _Socket) -> None:
        # Unanswered user requests are sent again on the next socket, first, in the order they were sent; restore
        # requests are rebuilt from the restore plan, which is kept until a socket finishes the restore.
        unanswered = [op for op in sock.inflight.values() if op.kind == "user"]
        waiting = [op for op in self._queue if op.kind == "user"]
        self._queue = deque(unanswered + waiting)
        sock.inflight.clear()
        for waiter in list(self._pongs.values()):
            if not waiter.done():
                waiter.set_exception(ConnectionError("connection closed"))
                waiter.exception()  # retrieved: a heartbeat waiter has no reader once its task is cancelled
        self._pongs.clear()

    def _fail_waiters(self, exc: BaseException) -> None:
        for op in self._queue:
            if op.future is not None and not op.future.done():
                op.future.set_exception(exc)
                op.future.exception()
        sock = self._sock
        if sock is not None:
            for op in sock.inflight.values():
                if op.future is not None and not op.future.done():
                    op.future.set_exception(exc)
                    op.future.exception()

    def _kick(self) -> None:
        sock = self._sock
        if sock is not None:
            sock.wake.set()

    async def _send(self, ws: Any, body: dict) -> None:
        await self._budget.take()
        await ws.send(json.dumps(body, separators=(",", ":")))

    async def _sender(self, ws: Any, sock: _Socket) -> None:
        while True:
            await sock.wake.wait()
            sock.wake.clear()
            while self._queue and sock.gate is None and sock.hello is not None:
                op = self._queue.popleft()
                body = dict(op.body)
                body["id"] = op.id
                if op.op == "subscribe" and not sock.first_ack:
                    # The first subscribe on a socket carries the resume cursor, and nothing more is sent until its
                    # answer (since_seq is only accepted on the first successful subscribe).
                    if op.resume and self.resume and self._cursor is not None:
                        body["since_seq"] = self._cursor[1]
                        body["boot_id"] = self._cursor[0]
                    sock.gate = op.id
                sock.inflight[op.id] = op
                await self._send(ws, body)

    async def _heartbeat(self, ws: Any, sock: _Socket) -> None:
        """Send ``{"op":"ping"}`` every ``heartbeat_s`` and close the socket (1001) once it has gone silent.

        The server answers one client message at a time and finishes a whole subscribe (replay and snapshots
        included) before it reads the next, so on a slow link a ``pong`` can wait behind a long run of frames. The
        socket therefore counts as alive while any frame arrived within the last ``heartbeat_timeout_s``, and the
        wait for the ``pong`` keeps extending while frames keep arriving. An ``error`` frame with the ping's ``id``
        answers it too. A socket with no frame at all for ``heartbeat_timeout_s`` (dead or half-open) is closed and
        the client reconnects. One heartbeat ping is outstanding at a time."""
        n = 0
        loop = asyncio.get_running_loop()
        while True:
            await asyncio.sleep(self.heartbeat_s)
            n += 1
            ping_id = f"hb-{n}"
            waiter = loop.create_future()
            self._pongs[ping_id] = waiter
            sock.heartbeat_id = ping_id
            try:
                await self._send(ws, {"op": "ping", "id": ping_id})
                if not await self._heartbeat_answered(waiter, sock):
                    self.heartbeat_failures += 1
                    sock.heartbeat_failed = True
                    log.warning("mobs_ws: no pong and no frame for %.1f s; reconnecting", self.heartbeat_timeout_s)
                    await ws.close(code=1001, reason="pong timeout")
                    return
            finally:
                sock.heartbeat_id = None
                self._pongs.pop(ping_id, None)

    async def _heartbeat_answered(self, waiter: asyncio.Future, sock: _Socket) -> bool:
        """True once the heartbeat ping is answered; False when the socket received no frame for
        ``heartbeat_timeout_s`` (counted from the newest frame, and never less than that after the ping)."""
        timeout = self.heartbeat_timeout_s
        deadline = time.monotonic() + timeout
        while not waiter.done():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                last = sock.last_frame_at
                if time.monotonic() - last >= timeout:
                    return False  # silent: no pong and no other frame
                deadline = last + timeout  # frames are still arriving (replay or snapshots ahead of the pong)
                continue
            try:
                await asyncio.wait_for(asyncio.shield(waiter), remaining)
            except asyncio.TimeoutError:
                pass
        return True

    # ------------------------------------------------------------ frames

    def _on_hello_frame(self, frame: dict, sock: _Socket) -> None:
        sock.hello = frame
        sock.hello_at = time.monotonic()
        sock.hello_seq = frame.get("seq") if _is_seq(frame.get("seq")) else None
        if frame.get("protocol") != PROTOCOL:
            log.warning("mobs_ws: hello protocol %r (this client speaks %d)", frame.get("protocol"), PROTOCOL)
        self._ever_hello = True
        self.hello = frame
        self.boot_id = frame.get("boot_id") if isinstance(frame.get("boot_id"), str) else None
        self.plan = frame.get("plan")
        self.station_scope = frame.get("station_scope")
        self.limits = frame.get("limits") if isinstance(frame.get("limits"), dict) else {}
        self.products = list(frame.get("products") or [])
        per_min = self.limits.get("messages_per_min")
        if _is_seq(per_min) and per_min > 0:
            self._budget.limit = max(1, min(per_min - 20, int(per_min * 0.95)))
        self._plan_restore(sock)
        sock.wake.set()

    def _plan_restore(self, sock: _Socket) -> None:
        """Queue the requests that rebuild the subscription on this socket, ahead of the user's requests."""
        if self._restore_plan is None:
            rules, exclusions = restore_rules(self.active)
            self._restore_plan = (rules, exclusions) if rules else None
        if self._restore_plan is None:
            if self.resume and self._cursor is not None and not self._ever_acked:
                for op in self._queue:  # resume_from=: the first subscribe of this client carries the cursor
                    if op.op == "subscribe":
                        op.resume = True
                        break
            return
        rules, exclusions = self._restore_plan
        resuming = self.resume and self._cursor is not None
        restore: list[_Op] = []
        for index, chunk in enumerate(chunk_rules([dict(rule) for rule in rules], self._max_rules())):
            body: dict[str, Any] = {"op": "subscribe", "rules": [dict(rule) for rule in chunk]}
            if index == 0:
                body["snapshot"] = (not resuming) and self._wants_snapshot
            else:
                body["snapshot"] = resuming or self._wants_snapshot  # past the first message there is no replay
            op = _Op("subscribe", body, self._new_id(), kind="restore")
            op.resume = index == 0 and resuming
            restore.append(op)
        for chunk in chunk_rules([dict(rule) for rule in exclusions], self._max_rules()):
            op = _Op("unsubscribe", {"op": "unsubscribe", "rules": chunk}, self._new_id(), kind="exclude")
            for rule in chunk:
                for product in rule["products"]:
                    op.suppress.setdefault(product, set()).update(rule["stations"])
                    sock.suppress.setdefault(product, set()).update(rule["stations"])
            restore.append(op)
        sock.restore_left = len(restore)
        self._queue = deque(restore + [op for op in self._queue if op.kind == "user"])

    def _restore_done(self, sock: _Socket, op: _Op) -> None:
        if op.kind == "exclude":
            for product, stations in op.suppress.items():
                held = sock.suppress.get(product)
                if held is not None:
                    held -= stations
                    if not held:
                        del sock.suppress[product]
        if op.kind in ("restore", "exclude"):
            sock.restore_left -= 1
            if sock.restore_left <= 0:
                self._restore_plan = None

    def _take_op(self, sock: _Socket, frame: dict) -> _Op | None:
        op_id = frame.get("id")
        if op_id is None or isinstance(op_id, (dict, list)):
            return None
        op = sock.inflight.pop(op_id, None)
        if op is not None and sock.gate == op_id:
            sock.gate = None
            sock.wake.set()
        return op

    async def _dispatch(self, frame: dict, sock: _Socket) -> None:
        kind = frame.get("type")
        if kind == "hello":
            await self._call(self.on_frame, frame)
            await self._call(self.on_hello, frame)
        elif kind == "subscribed":
            self._on_subscribed(frame, sock)
            await self._call(self.on_frame, frame)
            await self._call(self.on_subscribed, frame)
        elif kind == "unsubscribed":
            op = self._take_op(sock, frame)
            if isinstance(frame.get("active"), dict):
                self.active = frame["active"]
            if op is not None:
                self._restore_done(sock, op)
                _resolve(op, frame)
            await self._call(self.on_frame, frame)
            await self._call(self.on_unsubscribed, frame)
        elif kind == "event":
            if self._on_event(frame, sock):
                await self._call(self.on_frame, frame)
                await self._call(self.on_event, frame)
        elif kind == "snapshot":
            if not self._suppressed(sock, frame):
                self._book(frame.get("product"), frame.get("data"))
                await self._call(self.on_frame, frame)
                await self._call(self.on_snapshot, frame)
        elif kind == "snapshot_end":
            pending = sock.pending_cursor
            if pending is not None and (pending[1] is None or pending[1] == frame.get("id")):
                sock.pending_cursor = None
                self._advance_cursor(*pending[0])
            await self._call(self.on_frame, frame)
            await self._call(self.on_snapshot_end, frame)
        elif kind == "notice":
            self._on_notice(frame)
            await self._call(self.on_frame, frame)
            await self._call(self.on_notice, frame)
        elif kind == "error":
            beat = sock.heartbeat_id
            if beat is not None and frame.get("id") == beat:  # the server answered the heartbeat ping (with an error)
                waiter = self._pongs.get(beat)
                if waiter is not None and not waiter.done():
                    waiter.set_result(frame)
            await self._on_error(frame, sock)
            await self._call(self.on_frame, frame)
            await self._call(self.on_error, frame)
        elif kind == "pong":
            waiter = self._pongs.get(frame.get("id")) if not isinstance(frame.get("id"), (dict, list)) else None
            if waiter is not None and not waiter.done():
                waiter.set_result(frame)
            await self._call(self.on_frame, frame)
        else:
            await self._call(self.on_frame, frame)  # a frame type this version does not know: ignored

    def _on_subscribed(self, frame: dict, sock: _Socket) -> None:
        op = self._take_op(sock, frame)
        if isinstance(frame.get("active"), dict):
            self.active = frame["active"]
        if not sock.first_ack:
            sock.first_ack = True
            self._ever_acked = True
            replay = frame.get("replay")
            self.last_replay = replay if isinstance(replay, dict) else None
            boot = frame.get("boot_id") if isinstance(frame.get("boot_id"), str) else self.boot_id
            if boot is not None and sock.hello_seq is not None:
                mark = (boot, sock.hello_seq)
                follows = frame.get("snapshot") is True
                if isinstance(replay, dict) and replay.get("state") in ("partial", "none"):
                    sock.pending_cursor = (mark, frame.get("id"))  # applied when the fallback snapshots end
                elif replay is None:
                    if follows:
                        sock.pending_cursor = (mark, frame.get("id"))
                    else:
                        self._advance_cursor(*mark)
        if op is not None:
            self._restore_done(sock, op)
            _resolve(op, frame)

    def _advance_cursor(self, boot: str, seq: int) -> None:
        held = self._cursor
        if held is None or held[0] != boot or seq > held[1]:
            self._cursor = (boot, seq)

    def _suppressed(self, sock: _Socket, frame: dict) -> bool:
        stations = sock.suppress.get(frame.get("product"))
        return bool(stations) and frame.get("station") in stations

    def _on_event(self, frame: dict, sock: _Socket) -> bool:
        seq = frame.get("seq")
        if _is_seq(seq) and self.boot_id is not None:
            held = self._cursor
            if frame.get("replay") is True and held is not None and held[0] == self.boot_id and seq <= held[1]:
                self.duplicates_skipped += 1
                return False
            self._advance_cursor(self.boot_id, seq)
        if self._suppressed(sock, frame):
            return False
        self._book(frame.get("product"), frame.get("data"))
        return True

    def _on_notice(self, frame: dict) -> None:
        code = frame.get("code")
        if code == "awc_confirmed":
            held = self.latest.get("metar", {}).get(str(frame.get("station") or "").upper())
            if held is not None and held.get("versions") == frame.get("versions"):
                held["awc_confirmed"] = True
                held["awc_confirmed_at"] = frame.get("awc_confirmed_at")
        elif code == "station_late":
            self.late[str(frame.get("outage_id") or frame.get("station") or "")] = frame
        elif code == "station_recovered":
            self.late.pop(str(frame.get("outage_id") or frame.get("station") or ""), None)
            for key, held in list(self.late.items()):
                if held.get("station") == frame.get("station") and not frame.get("outage_id"):
                    self.late.pop(key, None)
        elif code == "feed":
            self.feed = list(frame.get("notices") or [])
        elif code == "forecast_run_ready":
            if isinstance(frame.get("model"), str):
                self.forecast_runs[frame["model"]] = frame
        elif code == "replay_truncated":
            self.replay_truncated = frame
        elif code in ("plan_changed", "subscription_trimmed"):
            if code == "plan_changed":
                self.plan = frame.get("plan", self.plan)
                self.station_scope = frame.get("station_scope", self.station_scope)
            if isinstance(frame.get("active"), dict):
                self.active = frame["active"]

    async def _on_error(self, frame: dict, sock: _Socket) -> None:
        self.last_error = frame
        op = self._take_op(sock, frame)
        if op is None:
            if frame.get("code") in PLAN_ERRORS:
                sock.access_error = frame  # the 4403 close follows
            return
        if op.kind == "user":
            if op.future is not None and not op.future.done():
                op.future.set_exception(SubscriptionError(frame))
            log.info("mobs_ws: %s refused: %s", op.op, frame.get("code"))
            return
        self._repair(op, frame, sock)

    def _repair(self, op: _Op, frame: dict, sock: _Socket) -> None:
        """A restore request was refused (the plan or the catalog changed while disconnected): drop what the server
        named and send the rest again, at most ``MAX_RESTORE_REPAIRS`` times."""
        rules = op.body.get("rules")
        index = frame.get("rule")
        dropped: dict[str, Any] = {"code": frame.get("code"), "message": frame.get("message")}
        if op.kind == "restore" and isinstance(rules, list) and _is_seq(index) and 0 <= index < len(rules) \
                and op.repairs < MAX_RESTORE_REPAIRS:
            rule = dict(rules[index])
            named = frame.get("stations")
            product = frame.get("product")
            if isinstance(named, list) and isinstance(rule["stations"], list):
                rule["stations"] = [code for code in rule["stations"] if code not in named]
                dropped.update(stations=named, products=rule["products"])
            elif named == "all" and rule["stations"] == "all" and frame.get("station_scope") == "us":
                rule["stations"] = "us"
                dropped.update(stations="all", replaced_by="us", products=rule["products"])
            elif isinstance(product, str) and isinstance(rule["products"], list):
                rule["products"] = [name for name in rule["products"] if name != product]
                dropped.update(stations=rule["stations"], products=[product])
            else:
                dropped.update(rule=rules[index])
                rule = None
            rules = [r for i, r in enumerate(rules) if i != index]
            if rule is not None and rule["stations"] and rule["products"]:
                rules.insert(index, rule)
            self.restore_dropped.append(dropped)
            if rules:
                op.body = {**op.body, "rules": rules}
                op.repairs += 1
                op.id = self._new_id()
                sock.restore_left += 1  # the same request, again
                self._queue.appendleft(op)
                sock.wake.set()
            self._restore_done(sock, op)
            log.info("mobs_ws: restore trimmed after %s", frame.get("code"))
            return
        dropped.update(request=op.body)
        self.restore_dropped.append(dropped)
        self._restore_done(sock, op)
        log.info("mobs_ws: restore request dropped after %s", frame.get("code"))

    # ------------------------------------------------------------ the newest records

    def _book(self, product: Any, data: Any) -> bool:
        if not self.keep_latest or not isinstance(product, str) or not isinstance(data, dict):
            return False
        book = self.latest.setdefault(product, {})
        icao = str(data.get("icao") or data.get("station") or "").upper()
        if product == "metar":
            if not icao:
                return False
            held = book.get(icao)
            if held is not None and not newer_than(data, held):
                return False
            book[icao] = dict(data)
            if "direct" in self.latest:
                drop_early_for(self.latest["direct"], data)
            return True
        if product == "hf":
            return merge_hf(book, data)
        if product == "cli":
            changed = merge_cli(book, data)
            if changed:
                _prune_days(book, icao, str(data.get("climate_date") or ""))
            return changed
        if product == "datis":
            return merge_datis(book, data)
        if product == "forecast":
            return merge_forecast(book, data)
        if product == "direct":
            return merge_early(book, data)
        if product == "dsm":
            key = (icao, str(data.get("lst_date") or ""), str(data.get("report_kind") or ""),
                   str(data.get("through_lst") or ""))
            held = book.get(key)
            rev = data.get("revision") if _is_seq(data.get("revision")) else -1
            held_rev = held.get("revision") if held is not None and _is_seq(held.get("revision")) else -1
            if held is not None and rev < held_rev:
                return False
            book[key] = dict(data)
            _prune_days(book, icao, key[1])
            return True
        if icao:
            book[icao] = dict(data)  # a product this version does not know: the last record per station
            return True
        return False

    # ------------------------------------------------------------ callbacks

    async def _call(self, callback: Callable[..., Any] | None, *args: Any) -> None:
        if callback is None:
            return
        try:
            result = callback(*args)
            if inspect.isawaitable(result):
                await result
        except asyncio.CancelledError:
            raise
        except Exception:  # noqa: BLE001 - a callback bug must not end the socket
            self.callback_errors += 1
            log.exception("mobs_ws: a callback raised")


KEEP_DAYS = 10  # CLI and DSM records kept per station (by their own date)


def _prune_days(book: dict, icao: str, day: str) -> None:
    try:
        cutoff = (date.fromisoformat(day) - timedelta(days=KEEP_DAYS)).isoformat()
    except ValueError:
        return
    for key in [key for key in book if isinstance(key, tuple) and key[0] == icao and len(key) > 1
                and isinstance(key[1], str) and key[1] < cutoff]:
        del book[key]


def _resolve(op: _Op, frame: dict) -> None:
    if op.future is not None and not op.future.done():
        op.future.set_result(frame)


def _decode(text: Any) -> dict | None:
    if isinstance(text, (bytes, bytearray)):
        try:
            text = text.decode()
        except UnicodeDecodeError:
            return None
    try:
        frame = json.loads(text)
    except (TypeError, ValueError):
        return None
    return frame if isinstance(frame, dict) else None


__all__ = [
    "CLOSE_ACCESS_ENDED",
    "CLOSE_IDLE",
    "CLOSE_MAX_AGE",
    "CLOSE_RATE_LIMITED",
    "COOLDOWN_4429_S",
    "DEFAULT_V2_URL",
    "HEARTBEAT_S",
    "HEARTBEAT_TIMEOUT_S",
    "LEGACY_WS_PATH",
    "MAX_RULES_PER_MESSAGE",
    "MAX_STATIONS_PER_MESSAGE",
    "PERMANENT_REFUSALS",
    "PLAN_ERRORS",
    "STATION_GROUPS",
    "V2_BACKOFF_CAP_S",
    "V2_BACKOFF_START_S",
    "V2_PRODUCTS",
    "MobsClient",
    "MobsRefusedError",
    "SubscriptionError",
    "chunk_rules",
    "is_legacy_refusal",
    "normalize_products",
    "normalize_rule",
    "normalize_stations",
    "restore_rules",
]
