"""Official client for MOBS /v1/ws/metar (protocol 4).

Promoted from examples/ws_client.py. Uses the ``websockets`` package
only. HTTP backfill uses urllib from the standard library.

Features: JSON ping every 20 s, 15 s pong timeout, exponential backoff
with jitter (reset after the first message or about 10 s of an open
socket; the 10 s timer starts when the socket opens), opt-in snapshot
and resume with since_seq and boot_id, GET /v1/metar/latest on a resume
fallback (boot_id change, partial, or none), dedupe on icao+versions
plus icao+obs_time+raw_metar, awc_confirmed last-wins per
(icao, versions), station_late / station_recovered / usage
handled (seq advances; usage is a point-in-time read), and
unknown frame types ignored. Filter and delta are opt-in on a
mid-session subscribe, not on the handshake query. Region (`state`,
`bbox`) and platform (`polymarket_com`, `polymarket_us`) grants are
also mid-session only. A socket may hold at most 10 grants;
`invalid_region`, `unknown_platform`, and `too_many_grants` are
exposed on last_error. Snapshot frames are marked cached. On
reconnect, grants are re-subscribed with since_seq and boot_id so
grant stations can be replayed (they cannot go on the handshake query).

0.20.0: ``latest`` never goes back to an older ``obs_time`` (a late revision of an
earlier report, a snapshot or an HTTP backfill no longer replaces a newer report);
the CLI product (``mobs.cli.{icao|kalshi|polymarket-us}``, ``new_cli_arrived``,
``on_cli``, ``cli_latest``), the kalshi platform channels, ``new_hfmetar_arrived``
(``on_hf``, ``hf_latest``), and the opt-in trader fields (``fields="trader"``, server
with the trader fields build).
0.19.0 (server v0.79.0+, the Free/Pro plans): named channels
``mobs.{metar|hf|datis}.{icao|polymarket|polymarket-us}`` with
``subscribe_channels()`` / ``unsubscribe_channels()`` (restored on reconnect),
``channel_name()``, the single-station REST helpers ``fetch_station()``
(``/v1/{metar|hf|datis}/{icao}``) and ``fetch_platforms()``
(``/v1/platforms``), and the plan error codes.
0.18.1: ``DatisRecord.amended`` (server v0.46.0+) and ``DatisRecord.to_dict()``.
0.18.0 (server v0.44.0+): per-station D-ATIS with ``datis=`` on the
handshake or ``subscribe_datis()`` mid-session (the key needs the
``datis`` scope), ``new_datis_arrived`` kept per (icao, type) newest
issued_at then revision, ``on_datis``, ``datis_fallback`` resync from
GET /v1/datis/latest, and ``feed_notice`` (``notices``,
``on_feed_notice``; opt out with ``notices=False``).

The token comes only from the caller or the MOBS_TOKEN environment
variable. It is never embedded.
"""
from __future__ import annotations

import asyncio
import json
import os
import random
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

DEFAULT_URL = "wss://mobs.ws/v1/ws/metar"
MAX_GRANTS = 10
KNOWN_PLATFORMS = frozenset({"kalshi", "polymarket_com", "polymarket_us"})
ERROR_CODES = frozenset(
    {
        "invalid_airports",
        "bad_request",
        "unknown_action",
        "too_many_airports",
        "invalid_region",
        "unknown_platform",
        "too_many_grants",
        "forbidden",
        "unavailable",
        # 0.19.0 (server v0.79.0+): channels and the Free/Pro plans.
        "unknown_channel",
        "not_in_plan",
        "airport_limit",
    }
)
CHANNEL_PRODUCTS = ("metar", "hf", "datis", "cli")
CHANNEL_PLATFORMS = ("kalshi", "polymarket", "polymarket-us")
# 0.20.0: mobs.cli.* exists for kalshi and polymarket-us only (there is no mobs.cli.polymarket).
CLI_PLATFORMS = ("kalshi", "polymarket-us")
_SLUG_FOR_CHANNEL = {"kalshi": "kalshi", "polymarket": "polymarket_com", "polymarket-us": "polymarket_us"}
# 0.20.0: the opt-in trader fields (server: fields=trader). None leaves records as they were.
FIELDS = ("trader",)
DATIS_TYPES = ("combined", "arr", "dep")
DATIS_UNSUPPORTED = "server does not support D-ATIS"
PING_EVERY_S = 20.0
PONG_TIMEOUT_S = 15.0
BACKOFF_START_S = 1.0
BACKOFF_CAP_S = 30.0
QUIET_OPEN_S = 10.0


def resolve_token(token: str | None = None) -> str:
    """Return the caller-supplied token, or MOBS_TOKEN from the environment."""
    value = token if token not in (None, "") else os.environ.get("MOBS_TOKEN") or ""
    if not value:
        raise ValueError("pass a token or set MOBS_TOKEN")
    return value


def next_backoff(delay: float, *, rand: Callable[[], float] = random.random) -> float:
    """Double, cap at about 30 s, then apply jitter (about 15-45 s at the cap)."""
    grown = min(delay * 2.0, BACKOFF_CAP_S)
    return grown * (0.5 + rand())


def should_retry(code: int | None) -> bool:
    return code != 4403


def _invalid_status_code(exc: InvalidStatus) -> int | None:
    response = getattr(exc, "response", None)
    return getattr(response, "status_code", None)


def connect_failure_code(exc: BaseException) -> int:
    """Map a failed connect to a close code: 401/403 -> 4403 (stop), else 1006."""
    if isinstance(exc, InvalidStatus) and _invalid_status_code(exc) in {401, 403}:
        return 4403
    return 1006


def _obs_time(record: dict) -> str | None:
    value = record.get("obs_time")
    return value if isinstance(value, str) and value else None


def _revision(record: dict) -> int | None:
    value = record.get("revision")
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def newer_than(incoming: dict, held: dict) -> bool:
    """Should ``incoming`` replace ``held`` as the station's latest?

    0.20.0: ``obs_time`` first. An older report never replaces a newer one, live or not (a
    late COR or national revision of an earlier report, a snapshot, a replay or an HTTP
    backfill); a later report always does. For the same ``obs_time``, a different
    ``versions`` wins (with the trader fields on, a lower ``revision`` does not), then a
    different body, then live over cached. Times are the server's ISO strings, which
    sort as text.
    """
    mine, theirs = _obs_time(incoming), _obs_time(held)
    if mine is not None and theirs is not None and mine != theirs:
        return mine > theirs
    if incoming.get("versions") != held.get("versions"):
        rev_in, rev_held = _revision(incoming), _revision(held)
        if rev_in is not None and rev_held is not None and rev_in != rev_held:
            return rev_in > rev_held
        return True
    if (incoming.get("icao"), incoming.get("obs_time"), incoming.get("raw_metar")) != (
        held.get("icao"),
        held.get("obs_time"),
        held.get("raw_metar"),
    ):
        return True
    return incoming.get("_live", False) and not held.get("_live", False)


def merge_record(latest: dict[str, dict], record: dict, *, live: bool = False) -> dict:
    """Dedupe on icao+versions; icao+obs_time+raw_metar is the body identity."""
    item = dict(record)
    item["_live"] = live
    icao = item.get("icao")
    if not icao:
        return latest
    held = latest.get(icao)
    if held is None or newer_than(item, held):
        latest[icao] = item
    return latest


def apply_awc_confirmed(latest: dict[str, dict], message: dict) -> dict:
    """Last-wins per (icao, versions). Ignore a versions the client never saw."""
    icao = message.get("icao")
    versions = message.get("versions")
    if not icao or versions is None:
        return latest
    held = latest.get(icao)
    if held is None or held.get("versions") != versions:
        return latest
    held["awc_confirmed"] = True
    held["awc_confirmed_at"] = message.get("awc_confirmed_at")
    return latest


def cli_key(record: dict) -> tuple[str, str]:
    return (str(record.get("icao") or "").upper(), str(record.get("climate_date") or ""))


_CLI_RANK = {"preliminary": 0, "final": 1, "corrected": 1}


def merge_cli(latest: dict[tuple[str, str], dict], record: dict) -> bool:
    """Keep the newest CLI record per (icao, climate_date). Returns True when ``latest`` changed.

    A full-day report (``final`` or ``corrected``) beats a ``preliminary`` one; between two of
    the same kind the later ``issuance_time`` wins. An identical copy (the snapshot of a record
    already held) is ignored. ``corrected`` means the values changed from the first final for
    that date; a same-value re-issue stays ``final``.
    """
    key = cli_key(record)
    if not key[0] or not key[1]:
        return False
    held = latest.get(key)
    if held is not None:
        if held == record:
            return False
        mine = (_CLI_RANK.get(str(record.get("issuance_type")), 0), str(record.get("issuance_time") or ""))
        theirs = (_CLI_RANK.get(str(held.get("issuance_type")), 0), str(held.get("issuance_time") or ""))
        if mine < theirs:
            return False
    latest[key] = dict(record)
    return True


def merge_hf(latest: dict[str, dict], record: dict) -> bool:
    """Keep the newest HF reading per icao (later ``obs_time`` wins). Returns True when it changed."""
    icao = str(record.get("icao") or "").upper()
    if not icao:
        return False
    held = latest.get(icao)
    if held is not None and str(record.get("obs_time") or "") <= str(held.get("obs_time") or ""):
        return False
    latest[icao] = dict(record)
    return True


@dataclass(frozen=True)
class DatisRecord:
    """One D-ATIS bulletin as the server sends it (``data[]`` of ``new_datis_arrived``,
    and ``GET /v1/datis`` rows).

    Record times end in ``+00:00`` (feed notice times and ``last_published_at`` on
    ``/v1/status`` end in ``Z``): ``issued_at`` is the broadcast's HHMMZ as
    ``YYYY-MM-DDTHH:MM:00+00:00`` (no milliseconds); ``arrived_at`` and ``source_time``
    carry milliseconds (``YYYY-MM-DDTHH:MM:SS.mmm+00:00``). ``datis_time`` is SWIM's
    ``DATISTime`` (ddhhmm) as sent, None from atis.info. Measure latency as
    ``arrived_at`` minus ``source_time``, never from ``issued_at``.

    ``amended`` (0.18.1, server v0.46.0+): True when the letter changed under the same
    ``issued_at`` as the station's held bulletin for that type (a real amendment,
    ``revision`` 0). The server omits the field otherwise; it reads as False here.
    """

    icao: str
    type: str
    letter: str
    issued_at: str
    datis_time: str | None
    text: str
    arrived_at: str
    source: str
    source_time: str | None
    revision: int
    versions: str
    amended: bool = False

    @classmethod
    def from_dict(cls, data: dict) -> "DatisRecord":
        return cls(
            icao=str(data.get("icao") or ""),
            type=str(data.get("type") or ""),
            letter=str(data.get("letter") or ""),
            issued_at=str(data.get("issued_at") or ""),
            datis_time=data.get("datis_time"),
            text=str(data.get("text") or ""),
            arrived_at=str(data.get("arrived_at") or ""),
            source=str(data.get("source") or ""),
            source_time=data.get("source_time"),
            revision=int(data.get("revision") or 0),
            versions=str(data.get("versions") or ""),
            amended=data.get("amended") is True,
        )

    def to_dict(self) -> dict:
        """The server's shape and field order; ``amended`` only when True (as the server sends it)."""
        out = {
            "icao": self.icao,
            "type": self.type,
            "letter": self.letter,
            "issued_at": self.issued_at,
            "datis_time": self.datis_time,
            "text": self.text,
            "arrived_at": self.arrived_at,
            "source": self.source,
            "source_time": self.source_time,
            "revision": self.revision,
            "versions": self.versions,
        }
        if self.amended:
            out["amended"] = True
        return out


def datis_key(record: dict) -> tuple[str, str]:
    return (str(record.get("icao") or "").upper(), str(record.get("type") or ""))


def merge_datis(latest: dict[tuple[str, str], dict], record: dict) -> bool:
    """Keep the newest bulletin per (icao, type): later issued_at, then higher revision.

    Returns True when ``latest`` changed. An older or identical copy (a snapshot
    behind a live frame, a resume refetch) is ignored.
    """
    key = datis_key(record)
    if not key[0] or not key[1]:
        return False
    held = latest.get(key)
    if held is not None:
        if record.get("versions") == held.get("versions"):
            return False
        mine = (str(record.get("issued_at") or ""), int(record.get("revision") or 0))
        theirs = (str(held.get("issued_at") or ""), int(held.get("revision") or 0))
        if mine < theirs:
            return False
    latest[key] = dict(record)
    return True


def _check_fields(fields: str | None) -> str | None:
    if fields is None:
        return None
    value = str(fields).strip().lower()
    if value not in FIELDS:
        raise ValueError('fields must be "trader" or None')
    return value


def handshake_url(
    base: str,
    airports: list[str],
    *,
    snapshot: bool = True,
    since_seq: int | None = None,
    boot_id: str | None = None,
    datis: list[str] | None = None,
    notices: bool = True,
    fields: str | None = None,
) -> str:
    parsed = urllib.parse.urlsplit(base)
    params = dict(urllib.parse.parse_qsl(parsed.query, keep_blank_values=True))
    params["airports"] = ",".join(airports)
    if datis:
        params["datis"] = ",".join(datis)
    if not notices:
        params["notices"] = "false"
    fields = _check_fields(fields)
    if fields:
        params["fields"] = fields
    if snapshot:
        params["snapshot"] = "true"
    if since_seq is not None and boot_id:
        params["since_seq"] = str(since_seq)
        params["boot_id"] = boot_id
    query = urllib.parse.urlencode(params)
    return urllib.parse.urlunsplit((parsed.scheme, parsed.netloc, parsed.path or "/v1/ws/metar", query, ""))


def latest_url(base: str, airports: list[str], path: str = "/v1/metar/latest", *, fields: str | None = None) -> str:
    parsed = urllib.parse.urlsplit(base)
    scheme = "https" if parsed.scheme in {"wss", "https"} else "http"
    netloc = parsed.netloc
    params = {"airports": ",".join(airports)}
    fields = _check_fields(fields)
    if fields:
        params["fields"] = fields
    query = urllib.parse.urlencode(params)
    return urllib.parse.urlunsplit((scheme, netloc, path, query, ""))


def fetch_latest(url: str, token: str, airports: list[str], *, fields: str | None = None) -> list[dict]:
    target = latest_url(url, airports, fields=fields)
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    request = urllib.request.Request(target, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            body = json.loads(response.read().decode())
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
        return []
    return list(body.get("data") or [])


def channel_name(product: str, target: str) -> str:
    """``mobs.{product}.{icao|platform}``, lower case: channel_name("metar", "KSEA") == "mobs.metar.ksea"."""
    product = str(product).lower()
    if product not in CHANNEL_PRODUCTS:
        raise ValueError(f"product must be one of {', '.join(CHANNEL_PRODUCTS)}")
    target = str(target).strip().lower()
    if not target:
        raise ValueError("target must be an ICAO code or a platform name")
    if product == "cli" and target in CHANNEL_PLATFORMS and target not in CLI_PLATFORMS:
        raise ValueError("there is no mobs.cli.polymarket; use mobs.cli.kalshi or mobs.cli.polymarket-us")
    return f"mobs.{product}.{target}"


def _http_base(base: str) -> tuple[str, str]:
    parsed = urllib.parse.urlsplit(base)
    return ("https" if parsed.scheme in {"wss", "https"} else "http"), parsed.netloc


def station_url(base: str, product: str, icao: str) -> str:
    """``/v1/{metar|hf|datis}/{icao}`` on the server behind ``base`` (a ws or http URL)."""
    product = str(product).lower()
    if product not in CHANNEL_PRODUCTS:
        raise ValueError(f"product must be one of {', '.join(CHANNEL_PRODUCTS)}")
    scheme, netloc = _http_base(base)
    return urllib.parse.urlunsplit((scheme, netloc, f"/v1/{product}/{str(icao).upper()}", "", ""))


def platforms_url(base: str, name: str | None = None) -> str:
    scheme, netloc = _http_base(base)
    path = "/v1/platforms" if name is None else f"/v1/platforms/{urllib.parse.quote(str(name).lower())}"
    return urllib.parse.urlunsplit((scheme, netloc, path, "", ""))


def _get_json(target: str, token: str | None) -> tuple[int, dict]:
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    request = urllib.request.Request(target, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return response.status, json.loads(response.read().decode())
    except urllib.error.HTTPError as exc:
        try:
            return exc.code, json.loads(exc.read().decode())
        except (ValueError, OSError):
            return exc.code, {}


def fetch_station(url: str, token: str, product: str, icao: str) -> dict:
    """GET /v1/{product}/{icao}: the whole body, ``{"channel", "icao", "data", ...}``.

    ``data`` is null when the station has no report yet. Raises ``MobsHTTPError`` on any
    non-200 answer (``code`` is the server's ``error``, e.g. ``not_in_plan`` or ``rate_limited``).
    """
    status, body = _get_json(station_url(url, product, icao), token)
    if status != 200:
        raise MobsHTTPError(status, body)
    return body


def fetch_platforms(url: str, name: str | None = None) -> dict:
    """GET /v1/platforms (or /v1/platforms/{name}); public, no key. Raises ``MobsHTTPError``."""
    status, body = _get_json(platforms_url(url, name), None)
    if status != 200:
        raise MobsHTTPError(status, body)
    return body


class MobsHTTPError(Exception):
    """A non-200 REST answer. ``status``, ``code`` (the body's ``error``) and ``body``."""

    def __init__(self, status: int, body: dict) -> None:
        self.status = status
        self.body = body if isinstance(body, dict) else {}
        self.code = self.body.get("error")
        super().__init__(f"HTTP {status}: {self.code or 'error'}: {self.body.get('message', '')}".rstrip(": "))


def datis_latest_url(base: str, icaos: list[str]) -> str:
    return latest_url(base, icaos, "/v1/datis/latest")


def fetch_datis_latest(url: str, token: str, icaos: list[str]) -> list[dict]:
    """GET /v1/datis/latest for the held D-ATIS codes (resume fallback); [] on any failure."""
    if not icaos:
        return []
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    request = urllib.request.Request(datis_latest_url(url, icaos), headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            body = json.loads(response.read().decode())
    except (urllib.error.URLError, TimeoutError, json.JSONDecodeError):
        return []
    return list(body.get("data") or [])



def _outage_key(message: dict) -> str:
    return str(message.get("outage_id") or message.get("icao") or "")


class MetarClient:
    """Reconnecting client for /v1/ws/metar."""

    fetch_latest = staticmethod(fetch_latest)
    fetch_datis_latest = staticmethod(fetch_datis_latest)

    def __init__(
        self,
        airports: list[str],
        *,
        token: str | None = None,
        url: str = DEFAULT_URL,
        snapshot: bool = True,
        resume: bool = True,
        state: str | None = None,
        bbox: dict | None = None,
        platform: str | None = None,
        on_record: Callable[[dict], Any] | None = None,
        on_frame: Callable[[dict], Any] | None = None,
        datis: list[str] | None = None,
        datis_types: list[str] | None = None,
        on_datis: Callable[[dict], Any] | None = None,
        notices: bool = True,
        on_feed_notice: Callable[[list[dict]], Any] | None = None,
        on_cli: Callable[[dict], Any] | None = None,
        on_hf: Callable[[dict], Any] | None = None,
        fields: str | None = None,
    ) -> None:
        self.url = url
        self.token = resolve_token(token)
        self.airports = [name.upper() for name in airports]
        self.snapshot = snapshot
        self.resume = resume
        self.on_record = on_record
        self.on_frame = on_frame
        self.latest: dict[str, dict] = {}
        self.boot_id: str | None = None
        self.seq: int | None = None
        self._delay = BACKOFF_START_S
        self._stop = asyncio.Event()
        self._ws: Any = None
        self.last_usage: dict | None = None
        self.last_late: dict | None = None
        self.last_recovered: dict | None = None
        self.lates: dict[str, dict] = {}  # latest station_late per outage_id
        self.last_error: dict | None = None
        self.held_icaos: list[str] = list(self.airports)
        self.states: list[str] = []
        self.bboxes: list[dict] = []
        self.platforms: list[str] = []
        self._session_open = False
        self._grant_resume_pending = False
        # 0.18.0: D-ATIS and feed notices.
        self.datis: list[str] = [str(name).upper() for name in (datis or [])]
        self.datis_types: list[str] | None = list(datis_types) if datis_types else None
        self.on_datis = on_datis
        self.datis_latest: dict[tuple[str, str], dict] = {}
        self.held_datis: list[str] = list(self.datis)
        self.datis_supported: bool | None = None  # None until the first subscription_updated
        self.notices_enabled = bool(notices)
        self.notices: list[dict] = []
        self.on_feed_notice = on_feed_notice
        self.held_datis_types: list[str] = []
        self._datis_types_pending = False
        # 0.19.0: named channels asked for with subscribe_channels(), restored on reconnect.
        self.channels: list[str] = []
        self.held_channels: list[str] = []
        # 0.20.0: CLI and HF frames, and the opt-in trader fields.
        self.on_cli = on_cli
        self.on_hf = on_hf
        self.cli_latest: dict[tuple[str, str], dict] = {}  # (icao, climate_date) -> newest CLI record
        self.hf_latest: dict[str, dict] = {}  # icao -> newest HF reading
        self.held_cli: list[str] = []
        self.held_hf: list[str] = []
        self.fields: str | None = _check_fields(fields)
        self.held_fields: str | None = None
        if state:
            self.states.append(str(state).upper())
        if bbox:
            self.bboxes.append(dict(bbox))
        if platform:
            self.platforms.append(str(platform).lower())

    def handshake_url(self) -> str:
        # Grants are mid-session only. If any are held, omit since_seq and
        # boot_id here so the post-connect resubscribe can be the one resume.
        use_resume = self.resume and not self.has_grants()
        return handshake_url(
            self.url,
            self.airports,
            snapshot=self.snapshot if not self.has_grants() else False,
            since_seq=self.seq if use_resume else None,
            boot_id=self.boot_id if use_resume else None,
            datis=self.datis,
            notices=self.notices_enabled,
            fields=self.fields,
        )

    def has_grants(self) -> bool:
        return bool(self.states or self.bboxes or self.platforms or self.channels)

    def handle_frame(self, message: dict) -> None:
        kind = message.get("type")
        if kind == "subscription_updated":
            if message.get("boot_id"):
                self.boot_id = message["boot_id"]
            if "icaos" in message and isinstance(message.get("icaos"), list):
                self.held_icaos = [str(item).upper() for item in message["icaos"]]
            if isinstance(message.get("channels"), list):
                self.held_channels = [str(item) for item in message["channels"]]
            self.held_cli = [str(item).upper() for item in message.get("cli_icaos") or []]
            self.held_hf = [str(item).upper() for item in message.get("hfmetar_icaos") or []]
            self.held_fields = message.get("fields") if isinstance(message.get("fields"), str) else None
            self._note_datis(message)
            if self._session_open:
                self._remember_grants_from(message)
            elif self.has_grants():
                self._grant_resume_pending = True
            self._session_open = True
            # Do not take seq from subscription_updated: it is the server's
            # current seq, and would skip replay frames not yet received.
        elif kind == "error":
            self.last_error = message
            if message.get("code") in {"forbidden", "unavailable"}:
                # The server knows D-ATIS but refused it (no datis scope, or the product is off).
                self.datis_supported = None
        elif kind == "resume":
            self._apply_resume(self._fetch_rows(self.held_icaos or self.airports))
            if message.get("datis_fallback") and self.held_datis:
                self._apply_datis(self.fetch_datis_latest(self.url, self.token, self.held_datis))
        elif kind == "new_datis_arrived":
            self._apply_datis(message.get("data") or [])
            if message.get("cached") is not True and message.get("seq") is not None:
                self._advance_seq(message["seq"])
        elif kind == "feed_notice":
            self.notices = list(message.get("notices") or [])
            if self.on_feed_notice is not None:
                self.on_feed_notice(self.notices)
        elif kind == "new_metar_arrived":
            live = message.get("cached") is False and message.get("replay") is False
            replayed = message.get("replay") is True
            for rec in message.get("data") or []:
                before = self.latest.get(rec.get("icao") or "")
                merge_record(self.latest, rec, live=live)
                self._emit(rec.get("icao"), before)
            if (live or replayed) and message.get("seq") is not None:
                self._advance_seq(message["seq"])
        elif kind == "new_cli_arrived":
            # CLI frames carry the server's current seq but are never replayed: do not advance seq.
            rec = message.get("data")
            if isinstance(rec, dict) and merge_cli(self.cli_latest, rec) and self.on_cli is not None:
                self.on_cli(self.cli_latest[cli_key(rec)])
        elif kind == "new_hfmetar_arrived":
            # Live only, no seq.
            rec = message.get("data")
            if isinstance(rec, dict) and merge_hf(self.hf_latest, rec) and self.on_hf is not None:
                self.on_hf(self.hf_latest[str(rec.get("icao") or "").upper()])
        elif kind == "awc_confirmed":
            if message.get("seq") is not None:
                self._advance_seq(message["seq"])
            icao = message.get("icao")
            before = dict(self.latest[icao]) if icao and icao in self.latest else None
            apply_awc_confirmed(self.latest, message)
            self._emit(icao, before)
        elif kind in {"station_late", "station_recovered", "usage"}:
            if message.get("seq") is not None:
                self._advance_seq(message["seq"])
            if kind == "usage":
                self.last_usage = message
            elif kind == "station_late":
                self.last_late = message
                self.lates[_outage_key(message)] = message
            else:
                self.last_recovered = message
                key = _outage_key(message)
                self.lates.pop(key, None)
                held = self.last_late
                if held is not None and _outage_key(held) == key:
                    self.last_late = None
        # Unknown types (pong, server_notice, error, and any later type) are ignored.
        if self.on_frame is not None:
            self.on_frame(message)

    def _advance_seq(self, seq: int) -> None:
        if self.seq is None or seq > self.seq:
            self.seq = seq

    def _note_datis(self, message: dict) -> None:
        first = not self._session_open
        if isinstance(message.get("datis_icaos"), list):
            self.datis_supported = True
            self.held_datis = [str(item).upper() for item in message["datis_icaos"]]
            if isinstance(message.get("datis_types"), list):
                self.held_datis_types = [str(item) for item in message["datis_types"]]
            # datis_types are subscribe-only: send the wanted types once per socket.
            if first and self.datis_types and set(self.datis_types) != set(self.held_datis_types):
                self._datis_types_pending = True
        elif self.datis_supported is True:
            self.held_datis = []
            self.held_datis_types = []
        elif self.datis and first:
            # Asked for D-ATIS and the first answer has no datis_icaos: the server predates
            # v0.44.0. A v0.44.0 server that refuses it follows with an error frame
            # (forbidden or unavailable), which resets this. METAR keeps working either way.
            self.datis_supported = False
            self.last_error = {"type": "error", "code": "unsupported", "message": DATIS_UNSUPPORTED}

    def _apply_datis(self, rows: list[dict]) -> None:
        for rec in rows:
            if isinstance(rec, dict) and merge_datis(self.datis_latest, rec):
                if self.on_datis is not None:
                    self.on_datis(self.datis_latest[datis_key(rec)])

    def _fetch_rows(self, airports: list[str]) -> list[dict]:
        if self.fields:
            return self.fetch_latest(self.url, self.token, airports, fields=self.fields)
        return self.fetch_latest(self.url, self.token, airports)

    def _apply_resume(self, rows: list[dict]) -> None:
        for rec in rows:
            before = self.latest.get(rec.get("icao") or "")
            merge_record(self.latest, rec, live=False)
            self._emit(rec.get("icao"), before)

    async def _handle_message(self, message: dict) -> None:
        if message.get("type") == "resume":
            rows = await asyncio.to_thread(self._fetch_rows, self.held_icaos or self.airports)
            self._apply_resume(rows)
            if message.get("datis_fallback") and self.held_datis:
                datis_rows = await asyncio.to_thread(self.fetch_datis_latest, self.url, self.token, self.held_datis)
                self._apply_datis(datis_rows)
            if self.on_frame is not None:
                self.on_frame(message)
            return
        self.handle_frame(message)

    def _emit(self, icao: str | None, before: dict | None) -> None:
        if not icao or self.on_record is None:
            return
        held = self.latest.get(icao)
        if held is not None and held is not before and held != before:
            self.on_record(held)

    async def request_usage(self) -> None:
        """Send {"action":"usage"} on the open socket, if any."""
        ws = self._ws
        if ws is not None:
            await ws.send(json.dumps({"action": "usage"}))

    def subscribe_body(
        self,
        icaos: list[str] | None = None,
        *,
        state: str | None = None,
        bbox: dict | None = None,
        platform: str | None = None,
        since_seq: int | None = None,
        boot_id: str | None = None,
        snapshot: bool | None = None,
        **fields: Any,
    ) -> dict[str, Any]:
        """Return the mid-session subscribe JSON object (exact wire format)."""
        body: dict[str, Any] = {"action": "subscribe"}
        if icaos is not None:
            body["icaos"] = [str(item).upper() for item in icaos]
        if state is not None:
            body["state"] = str(state).upper()
        if bbox is not None:
            body["bbox"] = dict(bbox)
        if platform is not None:
            body["platform"] = str(platform).lower()
        if since_seq is not None and boot_id:
            body["since_seq"] = since_seq
            body["boot_id"] = boot_id
        if snapshot is not None:
            body["snapshot"] = bool(snapshot)
        body.update(fields)
        return body

    def reconnect_subscribe_bodies(self) -> list[dict[str, Any]]:
        """Messages that restore explicit airports and grants after a reconnect.

        The first message may include one ``state``, one ``bbox``, and one
        ``platform`` plus ``icaos``, ``since_seq``, and ``boot_id`` so grant
        stations can be replayed. Further grants of the same kind, if any,
        are sent afterwards with ``snapshot: true`` and without resume
        (resume is once per socket), so those stations are restored by
        snapshot, not replay.
        """
        states = list(self.states)
        bboxes = list(self.bboxes)
        platforms = list(self.platforms)
        first = self.subscribe_body(
            icaos=list(self.airports) or None,
            state=states.pop(0) if states else None,
            bbox=bboxes.pop(0) if bboxes else None,
            platform=platforms.pop(0) if platforms else None,
            since_seq=self.seq if self.resume else None,
            boot_id=self.boot_id if self.resume else None,
            snapshot=True if self.snapshot else None,
        )
        if self.channels:
            first["channels"] = list(self.channels)
        bodies = [first]
        while states or bboxes or platforms:
            bodies.append(
                self.subscribe_body(
                    state=states.pop(0) if states else None,
                    bbox=bboxes.pop(0) if bboxes else None,
                    platform=platforms.pop(0) if platforms else None,
                    snapshot=True,
                )
            )
        return bodies

    def _remember_grants_from(self, message: dict) -> None:
        regions = message.get("regions") or []
        platforms = message.get("platforms") or []
        states: list[str] = []
        bboxes: list[dict] = []
        for item in regions:
            raw = str(item)
            if raw.lower().startswith("state:"):
                states.append(raw.split(":", 1)[1].upper())
            elif raw.lower().startswith("bbox:"):
                parts = raw.split(":", 1)[1].split(",")
                if len(parts) == 4:
                    try:
                        south, west, north, east = (float(part) for part in parts)
                    except ValueError:
                        continue
                    bboxes.append({"south": south, "west": west, "north": north, "east": east})
        self.states = states
        self.bboxes = bboxes
        # 0.19.0: a platform the server reports because of a metar platform channel stays a channel.
        via_channel = {_SLUG_FOR_CHANNEL[c.rsplit(".", 1)[1]] for c in self.channels
                       if c.startswith("mobs.metar.") and c.rsplit(".", 1)[1] in _SLUG_FOR_CHANNEL}
        self.platforms = [str(name).lower() for name in platforms if str(name).lower() not in via_channel]

    def _remember_outgoing_grants(self, body: dict) -> None:
        if body.get("state"):
            code = str(body["state"]).upper()
            if code not in self.states:
                self.states.append(code)
        if body.get("bbox") is not None:
            self.bboxes.append(dict(body["bbox"]))
        if body.get("platform"):
            name = str(body["platform"]).lower()
            if name not in self.platforms:
                self.platforms.append(name)
        if body.get("icaos"):
            held = set(self.airports)
            for item in body["icaos"]:
                code = str(item).upper()
                if code not in held:
                    self.airports.append(code)
                    held.add(code)

    async def subscribe(self, icaos: list[str] | None = None, **fields: Any) -> None:
        """Send a mid-session subscribe. Pass filter=, delta=, state=, bbox=, or platform=."""
        ws = self._ws
        if ws is None:
            return
        body = self.subscribe_body(icaos if icaos is not None else [], **fields)
        self._remember_outgoing_grants(body)
        await ws.send(json.dumps(body))

    async def unsubscribe(self, icaos: list[str] | None = None, **fields: Any) -> None:
        """Send a mid-session unsubscribe for icaos and/or a grant."""
        ws = self._ws
        if ws is None:
            return
        body: dict[str, Any] = {"action": "unsubscribe"}
        if icaos is not None:
            body["icaos"] = [str(item).upper() for item in icaos]
        if "state" in fields and fields["state"] is not None:
            body["state"] = str(fields["state"]).upper()
        if "bbox" in fields and fields["bbox"] is not None:
            body["bbox"] = dict(fields["bbox"])
        if "platform" in fields and fields["platform"] is not None:
            body["platform"] = str(fields["platform"]).lower()
        for key, value in fields.items():
            if key not in {"state", "bbox", "platform"}:
                body[key] = value
        await ws.send(json.dumps(body))

    async def subscribe_channels(self, channels: list[str]) -> None:
        """Subscribe named channels (``mobs.metar.ksea``, ``mobs.hf.kord``, ``mobs.metar.polymarket``).

        Free plans take ``mobs.hf.{icao}`` only; Pro takes every product and the platform channels.
        Refusals come back as ``error`` frames on ``last_error`` (``unknown_channel``,
        ``unknown_platform``, ``not_in_plan``, ``airport_limit``)."""
        names = [str(item).strip().lower() for item in channels]
        for name in names:
            if name not in self.channels:
                self.channels.append(name)
        ws = self._ws
        if ws is None:
            return
        await ws.send(json.dumps({"action": "subscribe", "channels": names}))

    async def unsubscribe_channels(self, channels: list[str]) -> None:
        names = [str(item).strip().lower() for item in channels]
        self.channels = [name for name in self.channels if name not in names]
        ws = self._ws
        if ws is None:
            return
        await ws.send(json.dumps({"action": "unsubscribe", "channels": names}))

    def _require_datis(self) -> None:
        if self.datis_supported is False:
            raise RuntimeError(DATIS_UNSUPPORTED)

    async def subscribe_datis(self, icaos: list[str], *, types: list[str] | None = None, snapshot: bool | None = None) -> None:
        """Add D-ATIS stations mid-session (the key needs the ``datis`` scope).

        Raises RuntimeError("server does not support D-ATIS") once the server has shown it
        has no D-ATIS (no ``datis_icaos`` on ``subscription_updated``).
        """
        self._require_datis()
        codes = [str(item).upper() for item in icaos]
        for code in codes:
            if code not in self.datis:
                self.datis.append(code)
        fields: dict[str, Any] = {"datis": codes}
        if types is not None:
            fields["datis_types"] = list(types)
            self.datis_types = list(types)
        ws = self._ws
        if ws is None:
            return
        body = self.subscribe_body(None, snapshot=snapshot, **fields)
        await ws.send(json.dumps(body))

    async def unsubscribe_datis(self, icaos: list[str]) -> None:
        """Drop D-ATIS stations mid-session; METAR stations are untouched."""
        self._require_datis()
        codes = {str(item).upper() for item in icaos}
        self.datis = [code for code in self.datis if code not in codes]
        for key in [key for key in self.datis_latest if key[0] in codes]:
            del self.datis_latest[key]
        ws = self._ws
        if ws is None:
            return
        await ws.send(json.dumps({"action": "unsubscribe", "datis": sorted(codes)}))

    async def set_fields(self, fields: str | None) -> None:
        """Turn the trader fields on (``"trader"``) or off (``None``) for this socket and later reconnects.

        Sends ``{"action": "subscribe", "fields": ...}``; the server echoes ``fields`` on
        ``subscription_updated`` (``held_fields``). Records already in ``latest`` keep their shape.
        """
        self.fields = _check_fields(fields)
        ws = self._ws
        if ws is not None:
            await ws.send(json.dumps({"action": "subscribe", "fields": self.fields}))

    async def set_notices(self, enabled: bool) -> None:
        """Turn ``feed_notice`` frames on or off for this socket (and later reconnects)."""
        self.notices_enabled = bool(enabled)
        ws = self._ws
        if ws is not None:
            await ws.send(json.dumps({"action": "subscribe", "notices": self.notices_enabled}))

    async def _flush_grant_resume(self) -> None:
        ws = self._ws
        if self._datis_types_pending and ws is not None:
            self._datis_types_pending = False
            await ws.send(json.dumps({"action": "subscribe", "datis": list(self.datis), "datis_types": list(self.datis_types or [])}))
        if not self._grant_resume_pending or ws is None:
            return
        self._grant_resume_pending = False
        for body in self.reconnect_subscribe_bodies():
            await ws.send(json.dumps(body))

    def stop(self) -> None:
        self._stop.set()
        ws = self._ws
        if ws is not None:
            try:
                asyncio.get_running_loop().create_task(ws.close())
            except RuntimeError:
                pass

    async def _session(self) -> str | int | None:
        headers = {"Authorization": f"Bearer {self.token}"}
        opened: float | None = None
        saw_message = False
        ping_task: asyncio.Task | None = None
        try:
            async with connect(self.handshake_url(), additional_headers=headers) as ws:
                opened = time.monotonic()
                self._ws = ws

                async def heartbeat() -> None:
                    while True:
                        await asyncio.sleep(PING_EVERY_S)
                        if self._stop.is_set():
                            return
                        await ws.send(json.dumps({"action": "ping"}))
                        try:
                            await asyncio.wait_for(pong.wait(), timeout=PONG_TIMEOUT_S)
                        except asyncio.TimeoutError:
                            await ws.close(code=1001, reason="pong timeout")
                            return
                        finally:
                            pong.clear()

                pong = asyncio.Event()
                ping_task = asyncio.create_task(heartbeat())
                self._session_open = False
                self._grant_resume_pending = False
                self._datis_types_pending = False
                async for text in ws:
                    if self._stop.is_set():
                        break
                    if not saw_message:
                        saw_message = True
                        self._delay = BACKOFF_START_S
                    message = json.loads(text)
                    if message.get("type") == "pong":
                        pong.set()
                    await self._handle_message(message)
                    await self._flush_grant_resume()
        except ConnectionClosed as exc:
            if saw_message or (opened is not None and time.monotonic() - opened >= QUIET_OPEN_S):
                self._delay = BACKOFF_START_S
            return exc.rcvd.code if exc.rcvd is not None else exc.sent.code if exc.sent is not None else 1006
        except (InvalidStatus, OSError, TimeoutError, asyncio.TimeoutError) as exc:
            return connect_failure_code(exc)
        finally:
            self._ws = None
            if ping_task is not None:
                ping_task.cancel()
        if opened is not None and (saw_message or time.monotonic() - opened >= QUIET_OPEN_S):
            self._delay = BACKOFF_START_S
        return None

    async def run_forever(self) -> None:
        self._stop = asyncio.Event()
        while not self._stop.is_set():
            code = await self._session()
            if self._stop.is_set():
                return
            if not should_retry(code if isinstance(code, int) else None):
                return
            wait = self._delay * (0.5 + random.random())
            self._delay = min(self._delay * 2.0, BACKOFF_CAP_S)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=wait)
                return
            except asyncio.TimeoutError:
                pass


class MetarExample(MetarClient):
    """Backward-compatible constructor: (url, token, airports)."""

    def __init__(self, url: str, token: str, airports: list[str], **kwargs) -> None:
        super().__init__(airports, token=token, url=url, **kwargs)
