"""Legacy client for MOBS /v1/ws/metar (protocol 4): ``MetarClient``.

From 0.23.0 the default client is ``mobs_ws.MobsClient`` (``/v2/ws``, module ``mobs_ws.v2``); this module keeps the
legacy socket working unchanged for existing integrations and grandfathered Sandbox keys, which only have
``/v1/ws/metar``. ``/v1/ws/metar`` and ``/v2/ws`` share one connection pool per account: never run both for the
same account at once.

Promoted from examples/ws_client.py. Uses the ``websockets`` package
only. HTTP backfill uses urllib from the standard library.

Features: JSON ping every 20 s, 15 s pong timeout, exponential backoff
with jitter (reset after the first message or about 10 s of an open
socket; the 10 s timer starts when the socket opens), opt-in snapshot
and resume with since_seq and boot_id, GET /v1/metar/latest on a resume
fallback (boot_id change, partial, or none), dedupe on icao+versions
(from 0.20.0 obs_time first, see newer_than; a repeat of a held report
does not call on_record again), awc_confirmed last-wins per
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

0.21.0 (server with forecasts, Python only): `ForecastRecord` / `ForecastDay`, forecast channels
(`mobs.fcst.{icao|platform}`) with `subscribe(forecasts=[...], fcst_models=[...])` and
`subscribe_forecasts()`, always sent as their own frame, `on_forecast` / `on_forecast_run`, `forecast_latest`,
and the REST helpers `forecast()`, `forecast_history()` and `forecast_runs()`. Forecast frames never touch `seq`,
`latest` or `on_record`; a server or an older client that does not know them ignores them.
0.20.0 (Plans v2): a 409 `platform_not_selected` handshake refusal stops the client
(`last_refusal`, `last_error`), 429/503 refusals back off and honour `Retry-After`, `kalshi` is a platform
channel and `cli` a product, the v2 error codes, `platform_slug()` / `platform_name()`, `plan_state` and
`lag`, `latest` never goes back to an older `obs_time` and an `awc_confirmed` copy beats an unconfirmed one
for the same `versions` (then the later frame), print classification fields (`print_class`, `platforms_class`)
are kept and read with `is_settlement_print()` / `qualifier()` (guidance only), CLI and HF frames
(`on_cli`, `cli_latest`, `on_hf`, `hf_latest`), the opt-in trader fields (`fields="trader"`), and
Direct feeds (experimental): `early=True`, `early_latest`, `on_early` (wire names unchanged).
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
import logging
import os
import random
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

_BEARER = re.compile(r"(?i)\bbearer\s+\S+")
_TOKEN_PARAM = re.compile(r"(?i)(token=)[^&#\s]+")


def _redact_key(text: str) -> str:
    """``text`` with an ``Authorization: Bearer`` value and any ``token=`` query value replaced by ``[redacted]``."""
    return _TOKEN_PARAM.sub(r"\1[redacted]", _BEARER.sub("Bearer [redacted]", text))


class _RedactKey(logging.Filter):
    """``websockets`` logs the handshake request line and headers at DEBUG level: the ``Authorization`` value and a
    ``token=`` in the URL never reach a log."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            message = record.getMessage()
        except Exception:  # noqa: BLE001 - a record that cannot be formatted is left to the logging module
            return True
        clean = _redact_key(message)
        if clean != message:
            record.msg, record.args = clean, ()
        return True


# The websockets library's own messages for MetarClient and MobsClient sockets (DEBUG: the handshake), redacted.
wire_log = logging.getLogger("mobs_ws.wire")
wire_log.addFilter(_RedactKey())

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
        # 0.20.0 (Plans v2): a Sandbox key's 30-seconds-behind-real-time feed is off; no platform chosen yet.
        "lag_unavailable",
        "platform_not_selected",
    }
)
CHANNEL_PRODUCTS = ("metar", "hf", "datis", "cli")
FCST_PREFIX = "mobs.fcst."
FORECAST_DETAILS = ("daily", "hourly")
MAX_FORECAST_STATIONS = 100  # one REST request
FORECAST_CHUNK = 50  # forecast channels per frame when they are sent again (after a reconnect, or the rest of a partly refused frame)
CHANNEL_PLATFORMS = ("polymarket", "polymarket-us", "kalshi")
_SLUG_FOR_CHANNEL = {"kalshi": "kalshi", "polymarket": "polymarket_com", "polymarket-us": "polymarket_us"}
_NAME_FOR_SLUG = {slug: name for name, slug in _SLUG_FOR_CHANNEL.items()}
# Close codes this client makes up for a refused handshake (not real WebSocket close codes).
CLOSE_AUTH = 4403  # 401/403: the key is not accepted. Stop.
CLOSE_PLATFORM_NOT_SELECTED = 4409  # 409: the account has no platform yet. Stop.
# A server's Retry-After above this is clamped (seconds).
MAX_RETRY_AFTER_S = 300.0
# 0.20.0: mobs.cli.* exists for kalshi and polymarket-us only (there is no mobs.cli.polymarket).
CLI_PLATFORMS = ("kalshi", "polymarket-us")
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
    return code not in (CLOSE_AUTH, CLOSE_PLATFORM_NOT_SELECTED)


def _invalid_status_code(exc: InvalidStatus) -> int | None:
    response = getattr(exc, "response", None)
    return getattr(response, "status_code", None)


def connect_failure_code(exc: BaseException) -> int:
    """Map a failed connect to a close code: 401/403 -> 4403 (stop), 409 -> 4409 (stop, 0.20.0:
    ``platform_not_selected`` does not clear until the account picks a platform), else 1006 (retry)."""
    if isinstance(exc, InvalidStatus):
        status = _invalid_status_code(exc)
        if status in {401, 403}:
            return CLOSE_AUTH
        if status == 409:
            return CLOSE_PLATFORM_NOT_SELECTED
    return 1006


def parse_retry_after(value: Any) -> float | None:
    """Seconds from a ``Retry-After`` header or ``retry_after_s`` body value; None when absent or unusable.

    Only the seconds form is read (the server sends seconds); an HTTP date gives None. Clamped to
    ``MAX_RETRY_AFTER_S``."""
    try:
        seconds = float(str(value).strip())
    except (TypeError, ValueError):
        return None
    if seconds != seconds or seconds < 0:  # NaN or negative
        return None
    return min(seconds, MAX_RETRY_AFTER_S)


def refusal_info(exc: BaseException) -> dict | None:
    """What a refused handshake said: ``{"status", "code", "message", "retry_after_s", "body"}``, or None
    when ``exc`` is not an HTTP refusal. ``retry_after_s`` is the ``Retry-After`` header, else the body's
    ``retry_after_s`` (both seconds). Never raises on a malformed header or body."""
    if not isinstance(exc, InvalidStatus):
        return None
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if status is None:
        return None
    body: dict = {}
    try:
        parsed = json.loads(getattr(response, "body", b"") or b"{}")
        if isinstance(parsed, dict):
            body = parsed
    except Exception:  # noqa: BLE001 - a bad body must not escape the reconnect loop
        pass
    header = None
    try:
        headers = getattr(response, "headers", None)
        if headers is not None:
            values = headers.get_all("Retry-After") if hasattr(headers, "get_all") else [headers.get("Retry-After")]
            header = values[0] if values else None
    except Exception:  # noqa: BLE001
        pass
    retry = parse_retry_after(header)
    if retry is None:
        retry = parse_retry_after(body.get("retry_after_s"))
    code, message = body.get("error"), body.get("message")
    return {"status": status, "code": code if isinstance(code, str) else None,
            "message": message if isinstance(message, str) else None, "retry_after_s": retry, "body": body}


def retry_wait(base: float, refusal: dict | None, *, rand: Callable[[], float] = random.random) -> float:
    """The wait before the next attempt: the jittered backoff ``base``, but never less than the server's
    ``Retry-After`` after a 429 or 503 handshake refusal. Past a ``Retry-After`` the client adds jitter
    (up to a quarter of it, at least 1 s) so refused clients do not all come back in the same second."""
    if refusal and refusal.get("status") in (429, 503) and refusal.get("retry_after_s"):
        wait = float(refusal["retry_after_s"])
        return max(base, wait + rand() * max(1.0, 0.25 * wait))
    return base


def platform_slug(name: str) -> str:
    """The grant slug for a platform channel name or a slug: ``platform_slug("polymarket") ==
    "polymarket_com"``, ``"polymarket-us"`` -> ``"polymarket_us"``, ``"kalshi"`` -> ``"kalshi"``.
    Raises ValueError for anything else."""
    key = str(name).strip().lower()
    if key in _SLUG_FOR_CHANNEL:
        return _SLUG_FOR_CHANNEL[key]
    if key in _NAME_FOR_SLUG:
        return key
    raise ValueError(f"unknown platform {name!r}; use one of {', '.join(CHANNEL_PLATFORMS)}")


def platform_name(slug: str) -> str:
    """The channel (and ``platforms_class``) name for a slug or name: ``platform_name("polymarket_com") ==
    "polymarket"``. Raises ValueError for anything else."""
    return _NAME_FOR_SLUG[platform_slug(slug)]


def platform_entry(record: dict | None, platform: str) -> dict | None:
    """The record's ``platforms_class`` entry for one platform, or None (no classification on the record, a
    platform the key is not entitled to, or an unknown platform name)."""
    if not isinstance(record, dict):
        return None
    table = record.get("platforms_class")
    if not isinstance(table, dict):
        return None
    try:
        entry = table.get(platform_name(platform))
    except ValueError:
        return None
    return entry if isinstance(entry, dict) else None


def is_settlement_print(record: dict | None, platform: str) -> bool | None:
    """``platforms_class[platform].settlement_print``: True when, by MOBS's reading of the platform's own
    published rules, this is the print that platform resolves on; False when it is not; None when the record
    has no classification for that platform (print classification is off for the key, the key does not
    cover the platform, the platform does not list the station, or ``record`` is not a dict). Guidance only: MOBS is not a platform's source and is unaffiliated with it, and the
    platform's own resolution is final."""
    entry = platform_entry(record, platform)
    if entry is None or not isinstance(entry.get("settlement_print"), bool):
        return None
    return entry["settlement_print"]


def qualifier(record: dict | None, platform: str) -> str | None:
    """The reason on a false ``platforms_class`` entry (``speci``, ``no_temp``, ``after_cutoff`` or
    ``awaiting_awc``), or None when there is none."""
    entry = platform_entry(record, platform)
    value = entry.get("qualifier") if entry else None
    return value if isinstance(value, str) else None


def _obs_time(record: dict) -> str | None:
    value = record.get("obs_time")
    return value if isinstance(value, str) and value else None


def _revision(record: dict) -> int | None:
    value = record.get("revision")
    return value if isinstance(value, int) and not isinstance(value, bool) else None


def newer_than(incoming: dict, held: dict) -> bool:
    """Whether ``incoming`` replaces ``held`` (0.20.0).

    ``obs_time`` first: an older report never replaces a newer one, live or not (a late COR or a national
    revision of an earlier report, a snapshot, a replay or an HTTP backfill); a later report always does. For
    the same ``obs_time``, a different ``versions`` is a new record (with the trader fields on, a lower
    ``revision`` does not replace a higher one). For the same ``versions``: a copy with ``awc_confirmed: true``
    beats one without it (never the other way round); then the later frame wins, except that a cached frame
    (snapshot, resume refetch) never replaces a live one from the same socket. A second ``new_metar_arrived``
    with the same ``versions`` is therefore an update (print classification adds the AWC copy after
    ``awc_confirmed``), and so is a snapshot on a new socket (held records are marked cached when a socket
    opens). Times are the server's ISO strings, which sort as text."""
    mine, theirs = _obs_time(incoming), _obs_time(held)
    if mine is not None and theirs is not None and mine != theirs:
        return mine > theirs
    if incoming.get("versions") != held.get("versions"):
        rev_in, rev_held = _revision(incoming), _revision(held)
        if rev_in is not None and rev_held is not None and rev_in != rev_held:
            return rev_in > rev_held
        return True
    incoming_confirmed = incoming.get("awc_confirmed") is True
    held_confirmed = held.get("awc_confirmed") is True
    if held_confirmed and not incoming_confirmed:
        return False
    if incoming_confirmed and not held_confirmed:
        return True
    return bool(incoming.get("_live", False) or not held.get("_live", False))


def merge_record(latest: dict[str, dict], record: dict, *, live: bool = False) -> dict:
    """Dedupe on icao+versions; icao+obs_time+raw_metar is the body identity."""
    item = dict(record)
    item["_live"] = live
    icao = item.get("icao")
    if not icao:
        return latest
    held = latest.get(icao)
    if held is None or newer_than(item, held):
        if held is not None and not live and held.get("versions") == item.get("versions"):
            # A cached copy of the same report: keep fields it lacks (a REST row has no per-socket opt-ins) and
            # the held ``ingest_age_s`` (a snapshot sends null).
            item = {**held, **item}
            if item.get("ingest_age_s") is None and held.get("ingest_age_s") is not None:
                item["ingest_age_s"] = held["ingest_age_s"]
        latest[icao] = item
    return latest


def _visible(record: dict | None) -> dict | None:
    """A record without the client's private ``_live`` mark (what a callback sees and what counts as a change)."""
    return None if record is None else {k: v for k, v in record.items() if k != "_live"}


MAX_OLDER_PER_STATION = 12  # superseded reports kept per station (see MetarClient.older)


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
    if message.get("type_confirmed") is True and "type_confirmed" in held:
        held["type_confirmed"] = True  # fields=trader: AWC's cache now shows this report's type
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
    ``DATISTime`` (ddhhmm) as sent, None when the source has no DATISTime. Measure latency as
    ``arrived_at`` minus ``source_time``, never from ``issued_at``.

    ``amended`` (0.18.1, server v0.46.0+): True when the letter changed under the same
    ``issued_at`` as the station's held bulletin for that type (a real amendment,
    ``revision`` 0). The server omits the field otherwise; it reads as False here.

    ``print_class`` and ``platforms_class`` (0.20.0) are present only while print classification is on for the
    key: ``print_class`` is ``"datis"`` and ``platforms_class`` has one ``{"settlement_print": false}`` entry per
    entitled platform that lists the station (guidance only). Both read as None when absent.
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
    print_class: str | None = None
    platforms_class: dict | None = field(default=None, hash=False)  # a dict: not hashable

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
            print_class=data.get("print_class") if isinstance(data.get("print_class"), str) else None,
            platforms_class=dict(data["platforms_class"]) if isinstance(data.get("platforms_class"), dict) else None,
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
        if self.print_class is not None:
            out["print_class"] = self.print_class
        if self.platforms_class is not None:
            out["platforms_class"] = dict(self.platforms_class)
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


def _str(value: Any) -> str | None:
    return value if isinstance(value, str) else None


def _int(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) else None


@dataclass(frozen=True)
class ForecastDay:
    """One station day of a forecast record (an entry of `days`).

    `basis` is `"local"` (the station's calendar day, daylight time included) or `"lst"` (midnight to midnight
    local standard time, only for stations with a climate-report id). Temperatures are strings with one decimal,
    exactly as the server sends them (like METAR records). `tmax_c` / `tmin_c` also use the model's own max/min
    windows that lie inside the day; `*_sampled_c` use the instant samples only. `step_h` is the widest gap
    between samples and `samples` their count. Model guidance, not an observation: it is not an official
    settlement source and equals no platform's print.

    `valid_from` / `valid_through` (0.22.0, `hrrr` only): the first and last forecast hour inside this day (UTC,
    RFC 3339). An HRRR run reaches 18 or 48 hours ahead, so its first and last days are partial and these say which
    part they cover. None for every other model, and None when the server sends null.
    """

    date: str
    basis: str
    tmax_c: str | None = None
    tmax_f: str | None = None
    tmax_sampled_c: str | None = None
    tmin_c: str | None = None
    tmin_f: str | None = None
    tmin_sampled_c: str | None = None
    step_h: int | float | None = None
    samples: int | float | None = None
    day_complete: bool = False
    valid_from: str | None = None
    valid_through: str | None = None

    @classmethod
    def from_dict(cls, data: dict) -> "ForecastDay":
        return cls(
            date=str(data.get("date") or ""),
            basis=str(data.get("basis") or ""),
            tmax_c=_str(data.get("tmax_c")),
            tmax_f=_str(data.get("tmax_f")),
            tmax_sampled_c=_str(data.get("tmax_sampled_c")),
            tmin_c=_str(data.get("tmin_c")),
            tmin_f=_str(data.get("tmin_f")),
            tmin_sampled_c=_str(data.get("tmin_sampled_c")),
            step_h=data["step_h"] if isinstance(data.get("step_h"), (int, float)) and not isinstance(data["step_h"], bool) else None,
            samples=data["samples"] if isinstance(data.get("samples"), (int, float)) and not isinstance(data["samples"], bool) else None,
            day_complete=data.get("day_complete") is True,
            valid_from=_str(data.get("valid_from")),
            valid_through=_str(data.get("valid_through")),
        )

    def to_dict(self) -> dict:
        return {
            "date": self.date,
            "basis": self.basis,
            "tmax_c": self.tmax_c,
            "tmax_f": self.tmax_f,
            "tmax_sampled_c": self.tmax_sampled_c,
            "tmin_c": self.tmin_c,
            "tmin_f": self.tmin_f,
            "tmin_sampled_c": self.tmin_sampled_c,
            "step_h": self.step_h,
            "samples": self.samples,
            "day_complete": self.day_complete,
            # hrrr only: the server sends these two keys on hrrr days and never on other models' days
            **({"valid_from": self.valid_from, "valid_through": self.valid_through}
               if self.valid_from is not None or self.valid_through is not None else {}),
        }


@dataclass(frozen=True)
class ForecastHour:
    """One hourly point (`hourly`, only with `detail="hourly"`)."""

    time: str
    temp_c: str | None = None
    temp_f: str | None = None
    dewpoint_c: str | None = None
    dewpoint_f: str | None = None

    @classmethod
    def from_dict(cls, data: dict) -> "ForecastHour":
        return cls(str(data.get("time") or ""), _str(data.get("temp_c")), _str(data.get("temp_f")),
                   _str(data.get("dewpoint_c")), _str(data.get("dewpoint_f")))

    def to_dict(self) -> dict:
        return {"time": self.time, "temp_c": self.temp_c, "temp_f": self.temp_f, "dewpoint_c": self.dewpoint_c,
                "dewpoint_f": self.dewpoint_f}


@dataclass(frozen=True)
class ForecastGrid:
    """`grid`: where the model value was taken. `km` is the distance to the nearest grid point;
    `interp` is `"bilinear"` (regular grids) or `"idw3"` (ICON's native grid), None when unknown."""

    lat: str | None = None
    lon: str | None = None
    km: str | None = None
    interp: str | None = None
    station_elev_m: int | float | None = None
    model_elev_m: int | float | None = None

    @classmethod
    def from_dict(cls, data: dict) -> "ForecastGrid":
        def num(value: Any) -> int | float | None:
            return value if isinstance(value, (int, float)) and not isinstance(value, bool) else None

        return cls(_str(data.get("lat")), _str(data.get("lon")), _str(data.get("km")), _str(data.get("interp")),
                   num(data.get("station_elev_m")), num(data.get("model_elev_m")))

    def to_dict(self) -> dict:
        return {"lat": self.lat, "lon": self.lon, "km": self.km, "interp": self.interp,
                "station_elev_m": self.station_elev_m, "model_elev_m": self.model_elev_m}


@dataclass(frozen=True)
class ForecastRecord:
    """One station, one model, one run (`data[]` of `new_forecast_arrived` and of `GET /v1/forecast/*`).

    `model` is `"gfs"`, `"ecmwf"`, `"icon"` or `"hrrr"` (0.22.0: HRRR, 28 stations, Platform and Pro). `run_time` is the model cycle (UTC); `revision` rises by one
    for each new run of a (station, model); `run_age_s` is the age when the frame or body was built.
    `horizon_h` is the last forecast hour in the record. `hourly` is None unless the request asked for hourly
    detail. `attribution` is the model's licence and source line: show it wherever you show the values.
    Model guidance: not an official forecast, and not an official settlement source. MOBS is unaffiliated with
    any platform. The dataclass is hashable; `key` is the dedupe key.
    """

    station: str
    model: str
    source: str
    run_time: str
    receipt_time: str
    run_age_s: int | None
    revision: int | None
    supersedes: str | None
    change: str
    horizon_h: int | None
    grid: ForecastGrid
    days: tuple[ForecastDay, ...]
    hourly: tuple[ForecastHour, ...] | None
    attribution: str

    @classmethod
    def from_dict(cls, data: dict) -> "ForecastRecord":
        days = data.get("days")
        hourly = data.get("hourly")
        return cls(
            station=str(data.get("station") or "").upper(),
            model=str(data.get("model") or ""),
            source=str(data.get("source") or ""),
            run_time=str(data.get("run_time") or ""),
            receipt_time=str(data.get("receipt_time") or ""),
            run_age_s=_int(data.get("run_age_s")),
            revision=_int(data.get("revision")),
            supersedes=_str(data.get("supersedes")),
            change=str(data.get("change") or ""),
            horizon_h=_int(data.get("horizon_h")),
            grid=ForecastGrid.from_dict(data["grid"] if isinstance(data.get("grid"), dict) else {}),
            days=tuple(ForecastDay.from_dict(d) for d in days if isinstance(d, dict)) if isinstance(days, list) else (),
            hourly=tuple(ForecastHour.from_dict(h) for h in hourly if isinstance(h, dict))
            if isinstance(hourly, list) else None,
            attribution=str(data.get("attribution") or ""),
        )

    @property
    def key(self) -> tuple[str, str, str, int | None]:
        """(station, model, run_time, revision): the server's dedupe key."""
        return (self.station, self.model, self.run_time, self.revision)

    def day(self, date: str, basis: str = "local") -> ForecastDay | None:
        """The entry for a YYYY-MM-DD date and basis (`"local"` or `"lst"`), or None."""
        for item in self.days:
            if item.date == date and item.basis == basis:
                return item
        return None

    def to_dict(self) -> dict:
        """The server's shape and field order (`run_age_s` as received)."""
        return {
            "station": self.station,
            "model": self.model,
            "source": self.source,
            "run_time": self.run_time,
            "receipt_time": self.receipt_time,
            "run_age_s": self.run_age_s,
            "revision": self.revision,
            "supersedes": self.supersedes,
            "change": self.change,
            "horizon_h": self.horizon_h,
            "grid": self.grid.to_dict(),
            "days": [d.to_dict() for d in self.days],
            "hourly": None if self.hourly is None else [h.to_dict() for h in self.hourly],
            "attribution": self.attribution,
        }


def _run_seconds(text: str) -> float | None:
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return (moment if moment.tzinfo else moment.replace(tzinfo=timezone.utc)).timestamp()


def forecast_key(record: dict) -> tuple[str, str]:
    return (str(record.get("station") or "").upper(), str(record.get("model") or ""))


def forecast_newer(incoming: dict, held: dict) -> bool:
    """True when `incoming` should replace `held` for the same (station, model): a later `run_time`, or the
    same run with a higher `revision`, or the same run and revision that now carries `hourly` (the socket
    asked for more detail). The same key again, or an older run, never replaces. Times are compared as instants (`Z` or `+00:00`), as text when one does not parse."""
    run, held_run = str(incoming.get("run_time") or ""), str(held.get("run_time") or "")
    if run != held_run:
        when, held_when = _run_seconds(run), _run_seconds(held_run)
        if when is not None and held_when is not None:
            if when != held_when:  # `Z` and `+00:00` spell the same instant
                return when > held_when
        else:
            return run > held_run
    rev, held_rev = _int(incoming.get("revision")), _int(held.get("revision"))
    rev, held_rev = -1 if rev is None else rev, -1 if held_rev is None else held_rev  # a missing revision is the lowest
    if rev != held_rev:
        return rev > held_rev
    return held.get("hourly") is None and isinstance(incoming.get("hourly"), list)


def merge_forecast(latest: dict[tuple[str, str], dict], record: dict) -> bool:
    """Keep the newest run per (station, model) in `latest`; True when `record` was stored."""
    station, model = forecast_key(record)
    if not station or not model or not isinstance(record.get("run_time"), str) or not record["run_time"]:
        return False
    held = latest.get((station, model))
    if held is not None and not forecast_newer(record, held):
        return False
    latest[(station, model)] = dict(record)
    return True


FCST_PLATFORMS = ("kalshi", "polymarket", "polymarket-us")


def forecast_channel(target: str) -> str:
    """`mobs.fcst.{icao|platform}`, lower case: forecast_channel("KLAX") == "mobs.fcst.klax"; platforms are
    `kalshi`, `polymarket` and `polymarket-us`. A full channel name is returned as it is (lower case)."""
    name = str(target).strip().lower()
    if name.startswith(FCST_PREFIX):
        name = name[len(FCST_PREFIX):]
    if not (re.fullmatch(r"[a-z0-9]{4}", name) or name in FCST_PLATFORMS):
        raise ValueError("target must be a four-character ICAO code or a platform name (kalshi, polymarket, polymarket-us)")
    return FCST_PREFIX + name


def _targets(items: Any) -> list[str]:
    """`forecasts=` as a list of channel names: None is empty and one string is one target (never its letters)."""
    if items is None:
        return []
    if isinstance(items, str):
        items = [items]
    out: list[str] = []
    for item in list(items):
        name = forecast_channel(item)
        if name not in out:
            out.append(name)
    return out


def _check_models(models: Any) -> list[str] | None:
    """A list of model ids, lower case. Only the shape is checked here (the server names the models it
    serves, so a new model needs no new SDK)."""
    if models is None:
        return None
    if isinstance(models, str):
        models = [models]
    out: list[str] = []
    for item in models:
        name = str(item).strip().lower()
        if not re.fullmatch(r"[a-z][a-z0-9_-]{1,15}", name):
            raise ValueError("fcst_models must be a list of model ids such as 'gfs', 'ecmwf', 'icon' or 'hrrr'")
        if name not in out:
            out.append(name)
    if not out:
        raise ValueError("fcst_models must not be empty")
    return out


def _check_detail(detail: str | None) -> str | None:
    if detail is None:
        return None
    if detail not in FORECAST_DETAILS:
        raise ValueError("fcst_detail must be 'daily' or 'hourly'")
    return detail


FORECAST_REFUSALS = frozenset({"not_in_plan", "airport_limit", "invalid_airports", "bad_request"})


def _is_forecast_error(message: dict) -> bool:
    """A refusal that is about forecasts: `reason: forecasts_not_live`, or `channels` that are all `mobs.fcst.*` (the
    server names the forecast channels in every forecast refusal; a mixed list is not one)."""
    channels = message.get("channels")
    return message.get("reason") == "forecasts_not_live" or (
        isinstance(channels, list) and bool(channels) and all(str(item).lower().startswith(FCST_PREFIX) for item in channels)
    )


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
    early: bool = False,
    fields: str | None = None,
) -> str:
    parsed = urllib.parse.urlsplit(base)
    params = dict(urllib.parse.parse_qsl(parsed.query, keep_blank_values=True))
    params["airports"] = ",".join(airports)
    if datis:
        params["datis"] = ",".join(datis)
    if not notices:
        params["notices"] = "false"
    if early:
        params["early"] = "experimental"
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
    """``/v1/{metar|hf|datis|cli}/{icao}`` on the server behind ``base`` (a ws or http URL)."""
    product = str(product).lower()
    if product not in CHANNEL_PRODUCTS:
        raise ValueError(f"product must be one of {', '.join(CHANNEL_PRODUCTS)}")
    scheme, netloc = _http_base(base)
    return urllib.parse.urlunsplit((scheme, netloc, f"/v1/{product}/{str(icao).upper()}", "", ""))


def platforms_url(base: str, name: str | None = None) -> str:
    scheme, netloc = _http_base(base)
    path = "/v1/platforms" if name is None else f"/v1/platforms/{urllib.parse.quote(str(name).lower())}"
    return urllib.parse.urlunsplit((scheme, netloc, path, "", ""))


def _get_json(target: str, token: str | None, *, unredirected: bool = False) -> tuple[int, dict]:
    """GET and decode. The forecast helpers pass `unredirected=True`: the key then goes in a header urllib does not
    copy to a redirect target (so a redirect never carries it anywhere, including back to the same host). The older
    helpers keep their 0.20 behaviour."""
    if unredirected:
        request = urllib.request.Request(target)
        if token:
            request.add_unredirected_header("Authorization", f"Bearer {token}")
    else:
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


def forecast_url(base: str, airports: list[str] | None = None, *, platform: str | None = None,
                 models: list[str] | None = None, detail: str | None = None) -> str:
    """`/v1/forecast/latest?airports=..&models=..&detail=..` (or `platform=..`) on the server behind `base`."""
    if (not airports) == (platform is None):
        raise ValueError("give airports=[...] or platform=..., not both and not neither")
    scheme, netloc = _http_base(base)
    params: dict[str, str] = {}
    if airports:
        codes: list[str] = []
        for code in ([airports] if isinstance(airports, str) else list(airports)):
            code = str(code).strip().upper()
            if not re.fullmatch(r"[A-Z0-9]{4}", code):
                raise ValueError("airports must be four-character ICAO codes")
            if code not in codes:
                codes.append(code)
        if len(codes) > MAX_FORECAST_STATIONS:
            raise ValueError(f"at most {MAX_FORECAST_STATIONS} stations per request")
        params["airports"] = ",".join(codes)
    else:
        name = _NAME_FOR_SLUG.get(str(platform).strip().lower(), str(platform))  # also the SDK's own slugs (polymarket_com)
        params["platform"] = forecast_channel(name)[len(FCST_PREFIX):]
    names = _check_models(models)
    if names:
        params["models"] = ",".join(names)
    if _check_detail(detail):
        params["detail"] = detail
    return urllib.parse.urlunsplit((scheme, netloc, "/v1/forecast/latest", urllib.parse.urlencode(params), ""))


def forecast(url: str, token: str, airports: list[str] | None = None, *, platform: str | None = None,
             models: list[str] | None = None, detail: str | None = None) -> list[ForecastRecord]:
    """GET /v1/forecast/latest: the newest run per station and model, as `ForecastRecord` (the key needs the
    `latest` scope and a plan with forecasts). Give `airports` (at most 100) or `platform` (`kalshi`,
    `polymarket`, `polymarket-us`). `models` defaults to every model the server serves; `detail` is
    `"daily"` (default) or `"hourly"`. Raises `MobsHTTPError` on any non-200 answer (`code` is the server's
    `error`: `not_in_plan`, `invalid_airports`, `airport_limit`, `bad_request`, `response_too_large`,
    `rate_limited`, `unavailable` with no run loaded)."""
    status, body = _get_json(forecast_url(url, airports, platform=platform, models=models, detail=detail), token, unredirected=True)
    if status != 200:
        raise MobsHTTPError(status, body)
    return [ForecastRecord.from_dict(row) for row in body.get("data") or [] if isinstance(row, dict)]


def forecast_history(url: str, token: str, icao: str, *, model: str | None = None, limit: int | None = None,
                     before: str | None = None) -> dict:
    """GET /v1/forecast/{icao}/runs: the whole body, `{"station", "model", "runs": [...]}`, newest first; each run
    has `run_time`, `receipt_time`, `revision` and `days` (daily highs and lows only). `limit` is 1 to 120;
    how far back it goes depends on the plan: Sandbox and Platform 7 days, Pro and plain file tokens 30 days, other grants 7 days (`limit` only
    trims what the plan allows). `before` (0.22.0, a server with HRRR on) is a run time such as
    "2026-12-13T18:00:00Z": only runs older than it, to page back through the plan's window (pass the oldest
    `run_time` of the previous page). A server without it answers 422. Raises `MobsHTTPError` on any non-200 answer."""
    scheme, netloc = _http_base(url)
    params: dict[str, str] = {}
    if model is not None:
        params["model"] = (_check_models([model]) or [""])[0]
    if limit is not None:
        if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= 120:
            raise ValueError("limit must be 1 to 120")
        params["limit"] = str(limit)
    if before is not None:
        if not isinstance(before, str) or not re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", before):
            raise ValueError("before must be a run time such as 2026-12-13T18:00:00Z")
        params["before"] = before
    code = str(icao).strip().upper()
    if not re.fullmatch(r"[A-Z0-9]{4}", code):
        raise ValueError("icao must be a four-character ICAO code (history is per station)")
    target = urllib.parse.urlunsplit((scheme, netloc, f"/v1/forecast/{code}/runs", urllib.parse.urlencode(params), ""))
    status, body = _get_json(target, token, unredirected=True)
    if status != 200:
        raise MobsHTTPError(status, body)
    return body


def forecast_runs(url: str, token: str | None = None) -> dict:
    """GET /v1/forecast/runs: which models are live. Without a key (or on Sandbox) each model has `state`
    (`"ok"` or `"late"`); a key with full timing also gets `run_time`, `receipt_time`, `run_age_s`, `stations` and
    `next_run_due`. Not rate limited. Raises `MobsHTTPError` on any non-200 answer."""
    scheme, netloc = _http_base(url)
    status, body = _get_json(urllib.parse.urlunsplit((scheme, netloc, "/v1/forecast/runs", "", "")), token, unredirected=True)
    if status != 200:
        raise MobsHTTPError(status, body)
    return body


class MobsHTTPError(Exception):
    """A non-200 REST answer. ``status``, ``code`` (the body's ``error``) and ``body``. ``retry_after_s`` is set by
    the 0.23.0 ``MobsREST`` helpers (``Retry-After``, else the body's ``retry_after_s``), else None."""

    retry_after_s: float | None = None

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


def official_covers_early(official: dict, early_rec: dict) -> bool:
    """True when ``official`` is the report ``early_rec`` was an early copy of: the same ``obs_time``, or a
    later METAR (a later SPECI does not retire an early METAR that AWC has not shown yet)."""
    mine, theirs = str(official.get("obs_time") or ""), str(early_rec.get("obs_time") or "")
    if not mine or not theirs:
        return False
    if mine == theirs:
        return True
    return mine > theirs and str(official.get("report_type") or "METAR").upper() != "SPECI"


def merge_early(early: dict[str, dict], record: dict) -> bool:
    """Keep the newest Direct feeds (experimental) print per icao (0.20.0). Returns True when ``early`` changed.

    An early print never goes into ``latest`` and is never an official record: it is a labeled copy from a
    national source, before AWC shows the report. A print for an older ``obs_time`` than the held one, an
    identical ``early_versions``, or the ``early_versions`` the held print superseded, is ignored; otherwise
    the later frame wins (including one with ``supersedes_early``)."""
    icao = str(record.get("icao") or "").upper()
    if not icao:
        return False
    if not record.get("obs_time"):
        return False  # nothing to match against an official report: never kept
    held = early.get(icao)
    if held is not None:
        if record.get("early_versions") == held.get("early_versions"):
            return False
        if held.get("supersedes_early") and record.get("early_versions") == held.get("supersedes_early"):
            return False
        if str(record.get("obs_time") or "") < str(held.get("obs_time") or ""):
            return False
    early[icao] = dict(record)
    return True


def drop_early_for(early: dict[str, dict], official: dict) -> bool:
    """Remove the held early print the ``official`` record replaces (see ``official_covers_early``).
    Returns True when one was removed."""
    icao = str(official.get("icao") or "").upper()
    held = early.get(icao)
    if held is None or not official_covers_early(official, held):
        return False
    del early[icao]
    return True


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
        early: bool = False,
        on_early: Callable[[dict], Any] | None = None,
        on_cli: Callable[[dict], Any] | None = None,
        on_hf: Callable[[dict], Any] | None = None,
        fields: str | None = None,
        on_revision: Callable[[dict], Any] | None = None,
        forecasts: list[str] | None = None,
        fcst_models: list[str] | None = None,
        fcst_detail: str | None = None,
        on_forecast: Callable[[dict], Any] | None = None,
        on_forecast_run: Callable[[dict], Any] | None = None,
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
        # 0.20.0: handshake refusals, and the opt-in Direct feeds (experimental) book (Platform and Pro, when the
        # server has them on). Early prints never enter ``latest``.
        self.last_refusal: dict | None = None
        self.early_enabled = bool(early)
        self.early_on = False  # what the server last echoed on subscription_updated
        self.early_latest: dict[str, dict] = {}
        self.on_early = on_early
        self.last_early_error: dict | None = None  # the last refused Direct feeds opt-in (also on last_error)
        # Plans v2 mirrors of the server's echo: plan_state (tier, platforms, rt_station, lag_s) and lag
        # (Sandbox: per channel, lag_s and realtime_stations). None until the server sends them.
        self.plan_state: dict | None = None
        self.lag: dict | None = None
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
        # 0.20.0: reports older than ``latest`` (a report a later one superseded, a late COR of an earlier report,
        # AWC's copy of an earlier routine METAR after a SPECI). ``latest`` never goes back to them and ``on_record``
        # is not called for them; ``on_revision`` is, when one is new or changes. icao -> obs_time -> record,
        # the newest MAX_OLDER_PER_STATION obs_times per station.
        self.on_revision = on_revision
        self.older: dict[str, dict[str, dict]] = {}
        # 0.21.0: forecasts. Never on the handshake: they are sent as their own subscribe frame after the first
        # subscription_updated of each socket (so a server without forecasts, or one rolled back, never costs a
        # METAR subscription), and restored the same way on reconnect.
        self.forecasts: list[str] = _targets(forecasts)
        self.fcst_models: list[str] | None = _check_models(fcst_models)
        self.fcst_detail: str | None = _check_detail(fcst_detail)
        self.on_forecast = on_forecast
        self.on_forecast_run = on_forecast_run
        self.forecast_latest: dict[tuple[str, str], dict] = {}  # (station, model) -> newest record
        self.forecast_runs: dict[str, dict] = {}  # model -> the newest forecast_run_ready
        self.held_forecast: list[str] = []  # subscription_updated.fcst_icaos
        self.held_fcst_models: list[str] = []
        self.held_fcst_detail: str | None = None
        self.last_forecast_error: dict | None = None  # the last refusal of a forecast subscribe (also last_error)
        self._forecast_pending = False
        # Names a plan or allowance refusal (not_in_plan, airport_limit) held back: kept, and sent last after a
        # reconnect. Names the server said have no forecast (invalid_airports) are dropped and listed here.
        self._forecast_refused: set[str] = set()
        self.forecast_dropped: list[str] = []
        self._fcst_opts_sent = False  # fcst_models / fcst_detail went out on this socket
        self._fcst_resend = False  # a refusal named only part of a frame: send the rest again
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
            early=self.early_enabled,
            fields=self.fields,
        )

    def has_grants(self) -> bool:
        return bool(self.states or self.bboxes or self.platforms or self.channels)  # forecasts are not grants

    def handle_frame(self, message: dict) -> None:
        kind = message.get("type")
        if kind == "subscription_updated":
            if message.get("boot_id"):
                self.boot_id = message["boot_id"]
            if "icaos" in message and isinstance(message.get("icaos"), list):
                self.held_icaos = [str(item).upper() for item in message["icaos"]]
            if isinstance(message.get("channels"), list):
                self.held_channels = [str(item) for item in message["channels"]]
            self.early_on = message.get("early") == "experimental"
            if not self.early_on:
                self.early_latest.clear()
            else:
                self.last_early_error = None
            self.held_cli = [str(item).upper() for item in message.get("cli_icaos") or []]
            self.held_hf = [str(item).upper() for item in message.get("hfmetar_icaos") or []]
            self.held_fields = message.get("fields") if isinstance(message.get("fields"), str) else None
            self.held_forecast = [str(item).upper() for item in message.get("fcst_icaos") or []]
            self.held_fcst_models = [str(item) for item in message.get("fcst_models") or []]
            self.held_fcst_detail = message.get("fcst_detail") if isinstance(message.get("fcst_detail"), str) else None
            if not self._session_open and self.forecasts:
                self._forecast_pending = True
            self.plan_state = message["plan_state"] if isinstance(message.get("plan_state"), dict) else None
            self.lag = message["lag"] if isinstance(message.get("lag"), dict) else None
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
            if _is_forecast_error(message):
                # A refused forecast subscribe (or the soft forecasts_not_live). It is its own frame, so nothing
                # else was affected; a data-product refusal below must not read it.
                self.last_forecast_error = message
                if message.get("code") in FORECAST_REFUSALS and isinstance(message.get("channels"), list):
                    # The server applies nothing from a refused subscribe, so one refused name must not cost the
                    # others on every reconnect.
                    named = {str(item).strip().lower() for item in message["channels"]}
                    seen = (len(self.forecast_dropped), len(self._forecast_refused))
                    if message.get("code") == "invalid_airports":
                        # No forecast for that station, and there will not be one: stop sending it.
                        self.forecasts = [name for name in self.forecasts if name not in named]
                        self.forecast_dropped += [name for name in sorted(named) if name not in self.forecast_dropped]
                        self._forecast_refused -= named
                    else:
                        # not_in_plan and airport_limit can pass later (plan restored, another socket closed): keep
                        # the names and send them after the others; never touch one this socket already holds.
                        held = {FCST_PREFIX + icao.lower() for icao in self.held_forecast}
                        self._forecast_refused |= {name for name in named if name in self.forecasts and name not in held}
                    if self._session_open and (len(self.forecast_dropped), len(self._forecast_refused)) != seen:
                        # The refused frame applied nothing, so the names that were fine in it are not held either:
                        # send them again now. It stops by itself: each round must park or drop a name not seen before.
                        self._fcst_resend = True
            elif message.get("code") in {"not_in_plan", "unavailable"} and str(message.get("message") or "").startswith(
                "Direct feeds (experimental)"
            ):
                # The Direct feeds opt-in was refused (and dropped). Detected by the server's message prefix, which
                # the public docs do not promise: ``last_error`` always has the frame whatever the wording.
                self.last_early_error = message
            elif message.get("code") in {"forbidden", "unavailable"} and self.datis_supported is not True:
                # The server knows D-ATIS but refused it (no datis scope, or the product is off).
                self.datis_supported = None
        elif kind == "resume":
            self._apply_resume(self._fetch_rows(self.held_icaos or self.airports))
            if message.get("datis_fallback") and self.held_datis:
                self._apply_datis(self.fetch_datis_latest(self.url, self.token, self.held_datis))
        elif kind == "new_forecast_arrived":
            # Never advances seq: forecast frames carry the current seq but are not in the replay buffer. Cached
            # and snapshot copies are deduped like live ones (the server may resend the newest run).
            data = message.get("data")
            self.last_forecast_error = None  # forecasts are flowing: the last refusal is history
            for rec in data if isinstance(data, list) else [data] if isinstance(data, dict) else []:
                if isinstance(rec, dict) and merge_forecast(self.forecast_latest, rec) and self.on_forecast is not None:
                    self.on_forecast(self.forecast_latest[forecast_key(rec)])
        elif kind == "forecast_run_ready":
            model, run = message.get("model"), message.get("run_time")
            if isinstance(model, str) and isinstance(run, str):
                held = self.forecast_runs.get(model)
                before = str(held.get("run_time") or "") if held is not None else ""
                new_s, old_s = _run_seconds(run), _run_seconds(before)
                if new_s is not None and old_s is not None:  # Z and +00:00 are the same instant
                    newer, same = new_s > old_s, new_s == old_s
                else:
                    newer, same = run > before, run == before
                if held is None or newer:
                    self.forecast_runs[model] = message
                    if self.on_forecast_run is not None:
                        self.on_forecast_run(message)
                elif same:
                    self.forecast_runs[model] = message  # the station count may have grown; no second callback
        elif kind == "new_datis_arrived":
            self._apply_datis(message.get("data") or [])
            if message.get("cached") is not True and message.get("seq") is not None:
                self._advance_seq(message["seq"])
        elif kind == "feed_notice":
            self.notices = list(message.get("notices") or [])
            if self.on_feed_notice is not None:
                self.on_feed_notice(self.notices)
        elif kind == "new_metar_arrived":
            replayed = message.get("replay") is True
            live = message.get("cached") is False  # a replayed frame is a live frame the client missed
            for rec in message.get("data") or []:
                self._ingest_metar(rec, live=live)
            if (live or replayed) and message.get("seq") is not None:
                self._advance_seq(message["seq"])
        elif kind == "early_metar_arrived":
            rec = message.get("early")
            icao_key = str(rec.get("icao") or "").upper() if isinstance(rec, dict) else ""
            official = self.latest.get(icao_key) if icao_key else None
            superseded = (self.older.get(icao_key) or {}).get(str(rec.get("obs_time") or "")) if icao_key else None
            if (official is not None and official_covers_early(official, rec)) or (
                superseded is not None and official_covers_early(superseded, rec)
            ):
                pass  # the official report is already held (as latest, or superseded by a later one): stale
            elif isinstance(rec, dict) and merge_early(self.early_latest, rec) and self.on_early is not None:
                self.on_early(self.early_latest[str(rec.get("icao") or "").upper()])
            if message.get("cached") is not True and message.get("seq") is not None:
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
            self._confirm_older(message)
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
            self._ingest_metar(rec, live=False)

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

    def _ingest_metar(self, rec: dict, *, live: bool) -> None:
        icao = rec.get("icao") or ""
        if not icao:
            return
        before = self.latest.get(icao)
        merge_record(self.latest, rec, live=live)
        now = self.latest.get(icao)
        if before is not None and now is not before and _obs_time(before) != _obs_time(now):
            self._keep_older(icao, before)  # a later report superseded it: keep it for its own updates
        drop_early_for(self.early_latest, rec)
        self._emit(icao, before)
        obs, top = _obs_time(rec), _obs_time(now) if now is not None else None
        if obs is not None and top is not None and obs < top:
            self._merge_older(icao, rec, live)

    def _keep_older(self, icao: str, record: dict) -> None:
        obs = _obs_time(record)
        if obs is None:
            return
        bucket = self.older.setdefault(icao, {})
        if obs not in bucket or newer_than(record, bucket[obs]):
            bucket[obs] = record
        for stale in sorted(bucket)[: max(0, len(bucket) - MAX_OLDER_PER_STATION)]:
            del bucket[stale]

    def _merge_older(self, icao: str, rec: dict, live: bool) -> None:
        obs = _obs_time(rec)
        if obs is None:
            return
        bucket = self.older.setdefault(icao, {})
        item = dict(rec)
        item["_live"] = live
        held = bucket.get(obs)
        if held is not None and not newer_than(item, held):
            return
        if held is not None and not live and held.get("versions") == item.get("versions"):
            item = {**held, **item}
            if item.get("ingest_age_s") is None and held.get("ingest_age_s") is not None:
                item["ingest_age_s"] = held["ingest_age_s"]
        bucket[obs] = item
        for stale in sorted(bucket)[: max(0, len(bucket) - MAX_OLDER_PER_STATION)]:
            del bucket[stale]
        if self.on_revision is not None and (held is None or _visible(held) != _visible(item)):
            self.on_revision(item)

    def _confirm_older(self, message: dict) -> None:
        icao, versions = message.get("icao"), message.get("versions")
        for held in (self.older.get(icao) or {}).values() if icao else ():
            if held.get("versions") != versions or held.get("awc_confirmed") is True:
                continue
            before = _visible(held)
            apply_awc_confirmed({icao: held}, message)
            if self.on_revision is not None and _visible(held) != before:
                self.on_revision(held)

    def _emit(self, icao: str | None, before: dict | None) -> None:
        if not icao or self.on_record is None:
            return
        held = self.latest.get(icao)
        if held is not None and held is not before and _visible(held) != _visible(before):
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
        """Send a mid-session subscribe. Pass filter=, delta=, state=, bbox=, or platform=.

        0.21.0: `forecasts=[...]` (ICAO codes or `kalshi` / `polymarket` / `polymarket-us`), `fcst_models=[...]` and
        `fcst_detail=` are sent as their own frame (see `subscribe_forecasts`), after the METAR frame when there is
        one; a call that has only those sends only the forecast frame. A `mobs.fcst.*` name in `channels=` is taken
        out of the METAR frame and sent the same way."""
        forecasts = fields.pop("forecasts", None)
        models = fields.pop("fcst_models", None)
        detail = fields.pop("fcst_detail", None)
        given = fields.pop("channels", None)
        extra: list[str] = []
        if given is not None:
            listed = [str(item).strip().lower() for item in ([given] if isinstance(given, str) else list(given))]
            extra = [name for name in listed if name.startswith(FCST_PREFIX)]
            rest = [name for name in listed if not name.startswith(FCST_PREFIX)]
            if rest or not extra:
                fields["channels"] = rest
        wants_forecast = forecasts is not None or models is not None or detail is not None or bool(extra)
        names = _targets(forecasts)  # all checked before anything is sent
        names += [name for name in _targets(extra) if name not in names]
        models, detail = _check_models(models), _check_detail(detail)
        if not wants_forecast or icaos is not None or fields:
            ws = self._ws
            if ws is not None:
                body = self.subscribe_body(icaos if icaos is not None else [], **fields)
                self._remember_outgoing_grants(body)
                await ws.send(json.dumps(body))
        if wants_forecast:
            await self.subscribe_forecasts(names, models=models, detail=detail)

    def forecast_body(self, targets: list[str] | None = None, *, models: list[str] | None = None,
                      detail: str | None = None) -> dict[str, Any]:
        """The forecast subscribe frame (exact wire format): `channels` `mobs.fcst.*` and, when given,
        `fcst_models` and `fcst_detail`. Nothing else rides in it."""
        body: dict[str, Any] = {"action": "subscribe"}
        if targets:
            body["channels"] = [forecast_channel(item) for item in targets]
        names = _check_models(models)
        if names is not None:
            body["fcst_models"] = names
        if _check_detail(detail) is not None:
            body["fcst_detail"] = detail
        return body

    def forecast_reconnect_bodies(self) -> list[dict[str, Any]]:
        """The frames that restore forecast subscriptions after a reconnect (none without stations): `fcst_models` /
        `fcst_detail` first, then the stations in chunks of 50 channels. Never any METAR key."""
        if not self.forecasts:
            return []
        bodies: list[dict[str, Any]] = []
        options = self.forecast_body(None, models=self.fcst_models, detail=self.fcst_detail)
        if len(options) > 1:
            bodies.append(options)
        good = [name for name in self.forecasts if name not in self._forecast_refused]
        parked = [name for name in self.forecasts if name in self._forecast_refused]
        for group in (good, parked):  # parked names (refused by plan or allowance before) go last, in frames of their own
            for start in range(0, len(group), FORECAST_CHUNK):
                bodies.append(self.forecast_body(group[start:start + FORECAST_CHUNK]))
        return bodies

    async def subscribe_forecasts(self, targets: list[str] | None = None, *, models: list[str] | None = None,
                                  detail: str | None = None) -> None:
        """Subscribe forecast stations (`"KLAX"` or a platform name) in their own frame, never mixed with METAR
        channels. `models` (`fcst_models`) and `detail` (`"daily"` or `"hourly"`) apply to every forecast station on
        this socket and are kept for reconnects, as are the stations; options set at construction go out in a frame
        of their own before the first stations of each socket. A refusal whose `channels` are all `mobs.fcst.*` (`not_in_plan`, `airport_limit`,
        `invalid_airports`) or the soft `unavailable` with `reason: forecasts_not_live` lands on
        `last_forecast_error` (and `last_error`), which stays until the next forecast error or forecast data. After
        a reconnect, an `invalid_airports` name is not sent again (it is listed in `forecast_dropped`), and a
        `not_in_plan` or `airport_limit` name is sent again, last. A refused frame applies nothing, options included. A server without forecasts answers the frame with an error: because
        it is a frame of its own, nothing else changes."""
        body = self.forecast_body(_targets(targets), models=models, detail=detail)
        for name in body.get("channels", []):
            if name not in self.forecasts:
                self.forecasts.append(name)
        if "fcst_models" in body:
            self.fcst_models = list(body["fcst_models"])
            for key in [key for key in self.forecast_latest if key[1] not in self.fcst_models]:
                del self.forecast_latest[key]  # a narrowed model list drops the runs it no longer covers
        if "fcst_detail" in body:
            self.fcst_detail = body["fcst_detail"]
        ws = self._ws
        if ws is not None:
            stored: dict[str, Any] = {}
            if self.fcst_models:
                stored["fcst_models"] = list(self.fcst_models)
            if self.fcst_detail:
                stored["fcst_detail"] = self.fcst_detail
            if "fcst_models" in body or "fcst_detail" in body:
                for key, value in stored.items():  # an options frame carries both stored keys
                    body.setdefault(key, value)
            elif body.get("channels") and not self._fcst_opts_sent and stored:
                # The options this client was built with (or set earlier) go to a socket that has not heard them,
                # in a frame of their own before the stations (as on a reconnect): a refused station cannot cost them.
                self._fcst_opts_sent = True
                await ws.send(json.dumps({"action": "subscribe", **stored}))
            if len(body) > 1:
                if "fcst_models" in body or "fcst_detail" in body:
                    self._fcst_opts_sent = True
                await ws.send(json.dumps(body))

    async def unsubscribe_forecasts(self, targets: list[str]) -> None:
        """Drop forecast stations (and their held runs); METAR channels are untouched."""
        names = _targets(targets)
        self.forecasts = [name for name in self.forecasts if name not in names]
        gone = {name[len(FCST_PREFIX):].upper() for name in names}
        for key in [key for key in self.forecast_latest if key[0] in gone]:
            del self.forecast_latest[key]
        ws = self._ws
        if ws is not None and names:
            await ws.send(json.dumps({"action": "unsubscribe", "channels": names}))

    async def unsubscribe(self, icaos: list[str] | None = None, **fields: Any) -> None:
        """Send a mid-session unsubscribe for icaos and/or a grant. `forecasts=[...]` and any `mobs.fcst.*` name in
        `channels=` go through `unsubscribe_forecasts` (their own frame)."""
        forecasts = fields.pop("forecasts", None)
        given = fields.pop("channels", None)
        names = _targets(forecasts)
        if given is not None:
            listed = [str(item).strip().lower() for item in ([given] if isinstance(given, str) else list(given))]
            names += [name for name in _targets([n for n in listed if n.startswith(FCST_PREFIX)]) if name not in names]
            rest = [name for name in listed if not name.startswith(FCST_PREFIX)]
            if rest or not names:
                fields["channels"] = rest
        only_forecasts = (forecasts is not None or bool(names)) and icaos is None and not fields
        ws = self._ws
        if only_forecasts or ws is None:
            if names:
                await self.unsubscribe_forecasts(names)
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
        if names:  # the forecast frame follows the METAR one
            await self.unsubscribe_forecasts(names)

    async def subscribe_channels(self, channels: list[str]) -> None:
        """Subscribe named channels (``mobs.metar.ksea``, ``mobs.hf.kord``, ``mobs.metar.polymarket``).

        Sandbox takes ``mobs.metar.*`` on its platform, Platform adds ``mobs.hf.*`` and ``mobs.cli.*``, and Pro takes every
        product and every platform (``mobs.datis.*`` is Pro only).
        Refusals come back as ``error`` frames on ``last_error`` (``unknown_channel``,
        ``unknown_platform``, ``not_in_plan``, ``airport_limit``)."""
        names = [str(item).strip().lower() for item in channels]
        forecast_names = _targets([name for name in names if name.startswith(FCST_PREFIX)])  # checked before any send
        names = [name for name in names if not name.startswith(FCST_PREFIX)]
        for name in names:
            if name not in self.channels:
                self.channels.append(name)
        ws = self._ws
        if ws is not None and (names or not forecast_names):
            await ws.send(json.dumps({"action": "subscribe", "channels": names}))
        if forecast_names:  # 0.21.0: forecast channels never share a frame with METAR channels, and follow it
            await self.subscribe_forecasts(forecast_names)

    async def unsubscribe_channels(self, channels: list[str]) -> None:
        names = [str(item).strip().lower() for item in channels]
        forecast_names = _targets([name for name in names if name.startswith(FCST_PREFIX)])
        names = [name for name in names if not name.startswith(FCST_PREFIX)]
        self.channels = [name for name in self.channels if name not in names]
        ws = self._ws
        if ws is not None and (names or not forecast_names):
            await ws.send(json.dumps({"action": "unsubscribe", "channels": names}))
        if forecast_names:
            await self.unsubscribe_forecasts(forecast_names)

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

    async def set_early(self, enabled: bool) -> None:
        """Opt the socket in or out of Direct feeds (experimental), the early prints (Platform and Pro, and only while the server
        has them on; a refusal arrives as an ``error`` frame on ``last_error``). Kept for reconnects."""
        self.early_enabled = bool(enabled)
        if not self.early_enabled:
            self.early_latest.clear()
        ws = self._ws
        if ws is not None:
            await ws.send(json.dumps({"action": "subscribe", "early": "experimental" if enabled else None}))

    async def _flush_grant_resume(self) -> None:
        ws = self._ws
        if self._datis_types_pending and ws is not None:
            self._datis_types_pending = False
            await ws.send(json.dumps({"action": "subscribe", "datis": list(self.datis), "datis_types": list(self.datis_types or [])}))
        if self._grant_resume_pending and ws is not None:
            self._grant_resume_pending = False
            for body in self.reconnect_subscribe_bodies():
                await ws.send(json.dumps(body))
        if self._fcst_resend and ws is not None and self._session_open:
            self._fcst_resend = False
            held = {FCST_PREFIX + icao.lower() for icao in self.held_forecast}
            rest = [name for name in self.forecasts if name not in self._forecast_refused and name not in held]
            if rest:
                options = self.forecast_body(None, models=self.fcst_models, detail=self.fcst_detail)
                if len(options) > 1:  # the refused frame applied nothing, its options included: same options, own frame
                    await ws.send(json.dumps(options))
                    self._fcst_opts_sent = True
            for start in range(0, len(rest), FORECAST_CHUNK):
                await ws.send(json.dumps(self.forecast_body(rest[start:start + FORECAST_CHUNK])))
        if self._forecast_pending and ws is not None:
            # Forecasts come last (the METAR resume and its replay are not queued behind forecast snapshots), once per
            # socket, after the first subscription_updated: the options in a frame of their own, then the stations in
            # chunks, so one refused name or option cannot cost the rest.
            self._forecast_pending = False
            bodies = self.forecast_reconnect_bodies()
            self._forecast_refused.clear()  # a name refused again is parked again by its refusal
            for body in bodies:
                if "fcst_models" in body or "fcst_detail" in body:
                    self._fcst_opts_sent = True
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
        self.last_refusal = None
        try:
            async with connect(self.handshake_url(), additional_headers=headers, logger=wire_log) as ws:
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
                # Records held from an earlier socket are no longer "live": this socket's snapshot or replay
                # may update them (a cached frame still never replaces a live one from this socket).
                for held in self.latest.values():
                    held["_live"] = False
                for bucket in self.older.values():
                    for held in bucket.values():
                        held["_live"] = False
                self._session_open = False
                self._forecast_pending = False
                self._fcst_opts_sent = False
                self._fcst_resend = False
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
            refusal = refusal_info(exc)
            if refusal is not None:
                self.last_refusal = refusal
                # 0.20.0: say why a handshake was refused. A 409 (platform_not_selected, Plans v2) stops the
                # client: retrying cannot fix it.
                self.last_error = {"type": "error", "code": refusal["code"] or f"http_{refusal['status']}",
                                   "message": refusal["message"] or "handshake refused",
                                   "status": refusal["status"]}
                if refusal["body"].get("account_url"):
                    self.last_error["account_url"] = refusal["body"]["account_url"]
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
            wait = retry_wait(self._delay * (0.5 + random.random()), self.last_refusal)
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
