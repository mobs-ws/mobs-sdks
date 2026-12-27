"""REST and file endpoints (0.23.0): the snapshot files, the history files and the current ``/v1`` REST routes.

``MobsREST`` is a small synchronous client (standard library only). Every call raises ``MobsHTTPError`` on a
non-2xx answer; plan refusals are ``PlanError`` (``plan_required``, ``snapshot_only``, ``not_in_plan``,
``history_not_in_plan``, ``key_limit`` ...), rate limits are ``RateLimitedError`` with ``retry_after_s``, and
retired routes (``410``) are ``RetiredError``. The key goes in an ``Authorization`` header that is never copied to
a redirect target, and is never logged.
"""

from __future__ import annotations

import gzip
import io
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
import zlib
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import date
from typing import Any

from mobs_ws._version import __version__
from mobs_ws.client import (
    CHANNEL_PLATFORMS,
    DATIS_TYPES,
    FIELDS,
    MobsHTTPError,
    _check_detail,
    _check_models,
    _NAME_FOR_SLUG,
    forecast_channel,
    FCST_PREFIX,
    parse_retry_after,
)

DEFAULT_BASE_URL = "https://mobs.ws"
MAX_AIRPORTS = 100  # one REST request
MAX_HISTORY_STATIONS = 100
HISTORY_PRODUCTS = ("metar", "hf", "datis", "cli", "dsm", "forecast", "direct")
HISTORY_MODELS = ("gfs", "ecmwf", "icon", "hrrr")
STATION_PRODUCTS = ("metar", "hf", "datis", "cli", "dsm")  # GET /v1/{product}/{icao}
HEALTH_HISTORY_DAYS = (7, 30, 90, 180)
PLAN_ERROR_CODES = frozenset({"plan_required", "snapshot_only", "not_in_plan", "history_not_in_plan", "key_limit",
                              "websocket_not_in_plan", "access_expired", "access_pending"})
# Routes the server answers with 410, and what replaced them.
RETIRED_ROUTES = {
    "/v1/ws": "/v2/ws (MobsClient); existing integrations keep /v1/ws/metar (MetarClient)",
    "/v1/latest": "GET /v1/metar/latest",
    "/v1/latency": "GET /v1/metar/latency",
    "POST /v1/account/trial": "Trial is a plan at /pricing; its data is the snapshot and history files",
}
USER_AGENT = f"mobs-ws/{__version__} (python)"

_ICAO = re.compile(r"[A-Za-z0-9]{4}")
_DAY = re.compile(r"\d{4}-\d{2}-\d{2}")


class PlanError(MobsHTTPError):
    """A refusal because of the plan: ``plan_required`` (no plan), ``snapshot_only`` (Trial on a REST data route),
    ``not_in_plan`` (a product, station or file outside the plan, or a legacy key on the files),
    ``history_not_in_plan`` (a day outside the plan's window: ``days``, ``oldest``), ``key_limit``,
    ``websocket_not_in_plan``, ``access_expired`` or ``access_pending``."""

    @property
    def plan(self) -> str | None:
        return self.body.get("plan")

    @property
    def upgrade_url(self) -> str | None:
        return self.body.get("upgrade_url")

    @property
    def snapshots(self) -> list[str]:
        return list(self.body.get("snapshots") or [])

    @property
    def history(self) -> str | None:
        return self.body.get("history")

    @property
    def days(self) -> int | None:
        return self.body.get("days")

    @property
    def oldest(self) -> str | None:
        return self.body.get("oldest")


class RateLimitedError(MobsHTTPError):
    """``429 rate_limited``: wait ``retry_after_s`` (the ``Retry-After`` header, else the body) before trying again."""


class RetiredError(MobsHTTPError):
    """``410``: the route is retired (see ``RETIRED_ROUTES``)."""


def http_error(status: int, body: Any, headers: Any = None) -> MobsHTTPError:
    """The error class for a non-2xx answer: ``RateLimitedError``, ``PlanError``, ``RetiredError`` or
    ``MobsHTTPError``. Every one has ``status``, ``code``, ``body`` and ``retry_after_s``."""
    body = body if isinstance(body, dict) else {}
    code = body.get("error")
    if status == 429 or code == "rate_limited":
        cls: type[MobsHTTPError] = RateLimitedError
    elif code in PLAN_ERROR_CODES:
        cls = PlanError
    elif status == 410:
        cls = RetiredError
    else:
        cls = MobsHTTPError
    error = cls(status, body)
    retry = None
    if headers is not None:
        try:
            retry = parse_retry_after(headers.get("Retry-After"))
        except Exception:  # noqa: BLE001 - a malformed header is ignored
            retry = None
    if retry is None:
        retry = parse_retry_after(body.get("retry_after_s"))
    error.retry_after_s = retry  # type: ignore[attr-defined]
    error.headers = dict(headers.items()) if headers is not None and hasattr(headers, "items") else {}  # type: ignore[attr-defined]
    return error


@dataclass
class Document:
    """One file or document. ``not_modified`` is True on ``304`` (``data`` is then None: keep your copy).

    ``etag`` is the validator to send next time (``etag=``). ``generated_at`` is ``X-Mobs-Generated-At``
    (snapshot files); ``snapshot_age_s`` is ``X-Mobs-Snapshot-Age``, sent only while the builder is behind."""

    status: int
    data: Any
    etag: str | None = None
    not_modified: bool = False
    generated_at: str | None = None
    snapshot_age_s: float | None = None
    headers: dict = field(default_factory=dict)


@dataclass
class HistoryDay:
    """A history day file: ``records`` are its lines, in arrival order (never sort by ``seq``).

    Each line is the ``/v2/ws`` event envelope plus ``boot_id``: ``{"type": "event", "product", "station",
    "seq", "boot_id", "data"}``."""

    product: str
    day: str
    records: list[dict]
    etag: str | None = None
    not_modified: bool = False
    status: int = 200


def _http_base(base_url: str) -> str:
    parts = urllib.parse.urlsplit(base_url)
    if parts.scheme in ("ws", "wss"):
        scheme = "https" if parts.scheme == "wss" else "http"
    elif parts.scheme in ("http", "https"):
        scheme = parts.scheme
    else:
        raise ValueError("base_url must be an http(s) URL such as https://mobs.ws")
    if not parts.netloc:
        raise ValueError("base_url must be an http(s) URL such as https://mobs.ws")
    return f"{scheme}://{parts.netloc}"


def _check_path(path: Any) -> None:
    """A path on ``base_url``: it starts with one ``/``. ``.evil.com/x``, ``@evil.com/x``, ``//evil.com/x`` (and
    backslash or control-character variants) would send the key to another host, so they raise ValueError."""
    if not isinstance(path, str) or not path.startswith("/") or path.startswith("//"):
        raise ValueError('path must start with a single "/", for example "/v1/status"')
    if "\\" in path or any(ord(char) < 0x21 or ord(char) == 0x7F for char in path):
        raise ValueError("path must not contain a backslash, a space or a control character")


def _icaos(airports: Any, *, limit: int = MAX_AIRPORTS, name: str = "airports") -> str:
    items = [airports] if isinstance(airports, str) else list(airports or [])
    codes: list[str] = []
    for item in items:
        for code in str(item).split(","):
            code = code.strip().upper()
            if not code:
                continue
            if not _ICAO.fullmatch(code):
                raise ValueError(f"{name} must be four-character ICAO codes")
            if code not in codes:
                codes.append(code)
    if not codes:
        raise ValueError(f"{name} must not be empty")
    if len(codes) > limit:
        raise ValueError(f"at most {limit} {name} per request")
    return ",".join(codes)


def _icao(icao: Any) -> str:
    code = str(icao).strip().upper()
    if not _ICAO.fullmatch(code):
        raise ValueError("icao must be a four-character ICAO code")
    return code


def _day(day: Any) -> str:
    if isinstance(day, date):
        return day.isoformat()
    text = str(day).strip()
    if not _DAY.fullmatch(text):
        raise ValueError("day must be a date or YYYY-MM-DD (the UTC arrival day)")
    return text


def _decoded(raw: bytes, headers: Any) -> bytes:
    encoding = str(headers.get("Content-Encoding") or "").strip().lower() if headers is not None else ""
    if encoding == "gzip" or raw[:2] == b"\x1f\x8b":
        try:
            return gzip.decompress(raw)
        except (OSError, EOFError, zlib.error):
            if encoding == "gzip":
                raise
    return raw


def _parse_json(raw: bytes) -> Any:
    if not raw:
        return None
    return json.loads(raw.decode("utf-8"))


def _error_body(raw: bytes, headers: Any) -> dict:
    try:
        parsed = _parse_json(_decoded(raw, headers))
        if isinstance(parsed, dict):
            return parsed
    except Exception:  # noqa: BLE001 - a text or broken body still raises the HTTP error
        pass
    text = raw[:300].decode("utf-8", "replace").strip() if raw and raw[:2] != b"\x1f\x8b" else ""
    return {"message": text} if text else {}


def _float(value: Any) -> float | None:
    try:
        return float(value) if value not in (None, "") else None
    except (TypeError, ValueError):
        return None


def iter_ndjson(stream: Any) -> Iterator[dict]:
    """The JSON objects of an NDJSON byte stream, one per line (blank lines skipped; a torn last line raises)."""
    for line in stream:
        line = line.strip()
        if not line:
            continue
        record = json.loads(line)
        if isinstance(record, dict):
            yield record


class MobsREST:
    """REST and files. ``token`` defaults to ``MOBS_TOKEN`` from the environment (public routes need none).

    Files (Trial, Core, Core+): ``snapshot_observations``, ``snapshot_forecasts``, ``history_index``,
    ``history_day``, ``iter_history_day``. REST data (Core: US stations; Core+: all): ``metar``,
    ``metar_latest``, ``metar_latency``, ``station`` (``/v1/{metar|hf|datis|cli|dsm}/{icao}``),
    ``station_latency``, ``datis``, ``datis_latest``, ``datis_history``, ``forecast_latest``,
    ``forecast_station``, ``forecast_history``. Public: ``forecast_runs``, ``platforms``, ``health``,
    ``health_history``, ``status``, ``stations``."""

    def __init__(self, token: str | None = None, *, base_url: str = DEFAULT_BASE_URL, timeout: float = 15.0) -> None:
        self._token = token if token not in (None, "") else (os.environ.get("MOBS_TOKEN") or None)
        self.base_url = _http_base(base_url)
        self.timeout = float(timeout)

    def __repr__(self) -> str:  # never shows the key
        return f"MobsREST(base_url={self.base_url!r})"

    # ------------------------------------------------------------ transport

    def _open(self, path: str, params: dict | None = None, *, etag: str | None = None, auth: bool = True,
              method: str = "GET") -> tuple[int, Any, Any]:
        """Open a request: ``(status, headers, response)``; ``response`` is None on 304. Raises ``http_error``."""
        _check_path(path)
        query = urllib.parse.urlencode({k: v for k, v in (params or {}).items() if v is not None})
        target = self.base_url + path + (f"?{query}" if query else "")
        parts = urllib.parse.urlsplit(target)
        if f"{parts.scheme}://{parts.netloc}" != self.base_url:  # belt and braces: the key only goes to base_url
            raise ValueError(f"path must stay on {self.base_url}")
        request = urllib.request.Request(target, method=method)
        request.add_header("User-Agent", USER_AGENT)
        request.add_header("Accept-Encoding", "gzip")
        if etag:
            request.add_header("If-None-Match", etag)
        if auth and self._token:
            request.add_unredirected_header("Authorization", f"Bearer {self._token}")
        try:
            response = urllib.request.urlopen(request, timeout=self.timeout)
        except urllib.error.HTTPError as exc:
            headers = exc.headers
            if exc.code == 304:
                exc.close()
                return 304, headers, None
            try:
                raw = exc.read()
            except OSError:
                raw = b""
            finally:
                exc.close()
            raise http_error(exc.code, _error_body(raw, headers), headers) from None
        return response.status, response.headers, response

    def request(self, path: str, params: dict | None = None, *, etag: str | None = None, auth: bool = True,
                head: bool = False) -> Document:
        """GET (or HEAD) any path on the server and decode the JSON body. The building block for new routes."""
        status, headers, response = self._open(path, params, etag=etag, auth=auth, method="HEAD" if head else "GET")
        if response is None:
            return Document(304, None, etag=headers.get("ETag") or etag, not_modified=True, headers=dict(headers.items()))
        with response:
            raw = b"" if head else response.read()
        data = None if head else _parse_json(_decoded(raw, headers))
        return Document(status, data, etag=headers.get("ETag"), generated_at=headers.get("X-Mobs-Generated-At"),
                        snapshot_age_s=_float(headers.get("X-Mobs-Snapshot-Age")), headers=dict(headers.items()))

    def _get(self, path: str, params: dict | None = None, *, auth: bool = True) -> Any:
        return self.request(path, params, auth=auth).data

    # ------------------------------------------------------------ files: snapshots and history

    def snapshot_observations(self, *, etag: str | None = None) -> Document:
        """GET /v1/snapshots/observations.json: every station's latest ``metar``, ``hf``, ``cli`` and ``dsm``
        (updated every 60 seconds). Pass the last ``etag`` to get ``not_modified=True`` while nothing changed.
        ``503 snapshot_not_ready`` (a ``MobsHTTPError`` with ``retry_after_s``) right after a server start."""
        return self.request("/v1/snapshots/observations.json", etag=etag)

    def snapshot_forecasts(self, *, etag: str | None = None) -> Document:
        """GET /v1/snapshots/forecasts.json: every station's latest GFS, ECMWF and ICON run, daily highs and lows."""
        return self.request("/v1/snapshots/forecasts.json", etag=etag)

    def history_index(self, *, etag: str | None = None) -> Document:
        """GET /v1/history: per product, the UTC days you can download (line count, size, ETag, gaps), newest
        first. Trial 7 days; Core and Core+ 30 days."""
        return self.request("/v1/history", etag=etag)

    def _history_params(self, product: str, stations: Any, models: Any) -> tuple[str, dict]:
        product = str(product).strip().lower()
        if not re.fullmatch(r"[a-z]{2,16}", product):
            raise ValueError(f"product must be one of {', '.join(HISTORY_PRODUCTS)}")
        params: dict[str, str] = {}
        if stations is not None:
            params["stations"] = _icaos(stations, limit=MAX_HISTORY_STATIONS, name="stations")
        if models is not None:
            if product != "forecast":
                raise ValueError("models= is for forecast day files only")
            names = [models] if isinstance(models, str) else list(models)
            cleaned = [str(name).strip().lower() for name in names if str(name).strip()]
            if not cleaned:
                raise ValueError("models must not be empty")
            params["models"] = ",".join(dict.fromkeys(cleaned))
        return product, params

    def _open_day(self, product: str, day: Any, stations: Any, models: Any, etag: str | None) -> tuple[str, str, int, Any, Any]:
        product, params = self._history_params(product, stations, models)
        day = _day(day)
        status, headers, response = self._open(f"/v1/history/{product}/{day}.ndjson", params, etag=etag)
        return product, day, status, headers, response

    def history_day(self, product: str, day: Any, *, stations: Any = None, models: Any = None,
                    etag: str | None = None) -> HistoryDay:
        """GET /v1/history/{product}/{day}.ndjson: one product's records for one UTC arrival day, in arrival order.

        ``stations`` (at most 100 ICAO codes) and, for ``forecast`` only, ``models`` (``gfs``, ``ecmwf``, ``icon``,
        ``hrrr``) filter it. Asks for gzip. ``403 history_not_in_plan`` (``PlanError`` with ``days`` and
        ``oldest``) outside the plan's window; ``404`` for a day that has not started. Use ``iter_history_day`` to
        stream a large file instead of holding it in memory."""
        product, day, status, headers, response = self._open_day(product, day, stations, models, etag)
        if response is None:
            return HistoryDay(product, day, [], etag=headers.get("ETag") or etag, not_modified=True, status=304)
        with response:
            records = list(iter_ndjson(io.BytesIO(_decoded(response.read(), headers))))
        return HistoryDay(product, day, records, etag=headers.get("ETag"), status=status)

    def iter_history_day(self, product: str, day: Any, *, stations: Any = None, models: Any = None) -> Iterator[dict]:
        """Stream a history day file line by line (same arguments as ``history_day``)."""
        _product, _day_text, _status, headers, response = self._open_day(product, day, stations, models, None)
        if response is None:
            return
        with response:
            encoding = str(headers.get("Content-Encoding") or "").strip().lower()
            stream = gzip.GzipFile(fileobj=response) if encoding == "gzip" else response
            yield from iter_ndjson(stream)

    # ------------------------------------------------------------ REST data routes (Core: US stations; Core+: all)

    def metar(self, airports: Any) -> dict:
        """GET /v1/metar?airports=: the latest report per airport, in request order (``data``)."""
        return self._get("/v1/metar", {"airports": _icaos(airports)})

    def metar_latest(self, airports: Any, *, fields: str | None = None) -> dict:
        """GET /v1/metar/latest?airports=: the latest report per airport plus ``missing``; call it after every
        WebSocket connect if you do not use snapshots. ``fields="trader"`` is still accepted."""
        params = {"airports": _icaos(airports)}
        if fields is not None:
            if fields not in FIELDS:
                raise ValueError(f"fields must be one of {', '.join(FIELDS)}")
            params["fields"] = fields
        return self._get("/v1/metar/latest", params)

    def metar_latency(self, airports: Any = None) -> dict:
        """GET /v1/metar/latency: 72-hour average latency per airport (every station in the plan without airports)."""
        return self._get("/v1/metar/latency", {"airports": _icaos(airports)} if airports else None)

    def station(self, product: str, icao: str) -> dict:
        """GET /v1/{product}/{icao} for ``metar``, ``hf``, ``datis``, ``cli`` or ``dsm``: ``{"data": ...}``
        (``data`` is null while the station has no record)."""
        product = str(product).strip().lower()
        if product not in STATION_PRODUCTS:
            raise ValueError(f"product must be one of {', '.join(STATION_PRODUCTS)}")
        return self._get(f"/v1/{product}/{_icao(icao)}")

    def station_latency(self, icao: str) -> dict:
        """GET /v1/metar/{icao}/latency."""
        return self._get(f"/v1/metar/{_icao(icao)}/latency")

    def _types(self, types: Any) -> str | None:
        if types is None:
            return None
        names = [types] if isinstance(types, str) else list(types)
        cleaned = [str(name).strip().lower() for part in names for name in str(part).split(",") if str(name).strip()]
        for name in cleaned:
            if name not in DATIS_TYPES:
                raise ValueError(f"types must be among {', '.join(DATIS_TYPES)}")
        return ",".join(dict.fromkeys(cleaned)) or None

    def datis(self, airports: Any, *, types: Any = None) -> dict:
        """GET /v1/datis?airports=&types=: the latest bulletin per airport and type (``combined``, ``arr``, ``dep``)."""
        return self._get("/v1/datis", {"airports": _icaos(airports), "types": self._types(types)})

    def datis_latest(self, airports: Any, *, types: Any = None) -> dict:
        """GET /v1/datis/latest?airports=&types=."""
        return self._get("/v1/datis/latest", {"airports": _icaos(airports), "types": self._types(types)})

    def datis_history(self, airport: str, *, type: str | None = None, hours: int | None = None) -> dict:
        """GET /v1/datis/history?airport=&type=&hours=: every published version, newest first (default 24 hours)."""
        params: dict[str, Any] = {"airport": _icao(airport)}
        if type is not None:
            params["type"] = self._types(type)
        if hours is not None:
            if isinstance(hours, bool) or not isinstance(hours, int) or hours < 1:
                raise ValueError("hours must be a positive integer")
            params["hours"] = str(hours)
        return self._get("/v1/datis/history", params)

    def forecast_latest(self, airports: Any = None, *, platform: str | None = None, models: Any = None,
                        detail: str | None = None) -> dict:
        """GET /v1/forecast/latest: the latest run per station and model. Give ``airports`` (at most 100) or
        ``platform`` (``kalshi``, ``polymarket``, ``polymarket-us``), not both. ``detail`` is ``daily`` or
        ``hourly``; ``models`` defaults to every model the server serves for the plan."""
        if (airports is None) == (platform is None):
            raise ValueError("give airports=[...] or platform=..., not both and not neither")
        params: dict[str, Any] = {}
        if airports is not None:
            params["airports"] = _icaos(airports)
        else:
            name = _NAME_FOR_SLUG.get(str(platform).strip().lower(), str(platform).strip().lower())
            if name not in CHANNEL_PLATFORMS:
                raise ValueError(f"platform must be one of {', '.join(CHANNEL_PLATFORMS)}")
            params["platform"] = forecast_channel(name)[len(FCST_PREFIX):]
        names = _check_models(models)
        if names:
            params["models"] = ",".join(names)
        if _check_detail(detail):
            params["detail"] = detail
        return self._get("/v1/forecast/latest", params)

    def forecast_station(self, icao: str, *, models: Any = None, detail: str | None = None) -> dict:
        """GET /v1/forecast/{icao}: the latest run of each model for one station."""
        params: dict[str, Any] = {}
        names = _check_models(models)
        if names:
            params["models"] = ",".join(names)
        if _check_detail(detail):
            params["detail"] = detail
        return self._get(f"/v1/forecast/{_icao(icao)}", params)

    def forecast_history(self, icao: str, *, model: str | None = None, limit: int | None = None,
                         before: str | None = None) -> dict:
        """GET /v1/forecast/{icao}/runs: earlier runs, newest first (``limit`` 1 to 120; ``before`` pages back)."""
        params: dict[str, Any] = {}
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
        return self._get(f"/v1/forecast/{_icao(icao)}/runs", params)

    # ------------------------------------------------------------ public routes (no key needed)

    def forecast_runs(self, *, etag: str | None = None) -> Document:
        """GET /v1/forecast/runs: which models are served and whether each run is on time (more with a key)."""
        return self.request("/v1/forecast/runs", etag=etag)

    def platforms(self, name: str | None = None) -> dict:
        """GET /v1/platforms or /v1/platforms/{name}: the platform station lists."""
        path = "/v1/platforms" if name is None else f"/v1/platforms/{urllib.parse.quote(str(name).strip().lower())}"
        return self._get(path, auth=False)

    def health(self, *, etag: str | None = None) -> Document:
        """GET /v1/health: overall state and ``ok``/``late`` per station (detailed timing with a key)."""
        return self.request("/v1/health", etag=etag)

    def health_history(self, days: int | None = None, *, etag: str | None = None) -> Document:
        """GET /v1/health/history?days=7|30|90|180: daily uptime per component and incidents."""
        if days is not None and days not in HEALTH_HISTORY_DAYS:
            raise ValueError("days must be 7, 30, 90 or 180")
        return self.request("/v1/health/history", {"days": str(days)} if days is not None else None, etag=etag,
                            auth=False)

    def status(self) -> dict:
        """GET /v1/status: process states (the full snapshot with a key)."""
        return self._get("/v1/status")

    def stations(self) -> Any:
        """GET /v1/stations: the station catalog."""
        return self._get("/v1/stations", auth=False)


__all__ = [
    "DEFAULT_BASE_URL",
    "HEALTH_HISTORY_DAYS",
    "HISTORY_MODELS",
    "HISTORY_PRODUCTS",
    "MAX_AIRPORTS",
    "MAX_HISTORY_STATIONS",
    "PLAN_ERROR_CODES",
    "RETIRED_ROUTES",
    "STATION_PRODUCTS",
    "Document",
    "HistoryDay",
    "MobsREST",
    "PlanError",
    "RateLimitedError",
    "RetiredError",
    "http_error",
    "iter_ndjson",
]
