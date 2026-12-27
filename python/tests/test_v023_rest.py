"""0.23.0: MobsREST (snapshot files, history files, REST routes) and the mobs-ws command, against local servers."""

from __future__ import annotations

import gzip
import json
import threading
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import mobs_ws
from mobs_ws import MobsHTTPError, MobsREST, PlanError, RateLimitedError, RetiredError, http_error
from mobs_ws import __main__ as cli
from mobs_ws import v2 as v2mod

TOKEN = "local-test-token"
LINES = [  # a history day file: arrival order, seq not sorted (two boots), the v2 event envelope plus boot_id
    {"type": "event", "product": "metar", "station": "KNYC", "seq": 912877, "boot_id": "7c41d09e2b5a6f13",
     "data": {"icao": "KNYC", "obs_time": "2026-12-20T13:51:00+00:00", "versions": "2026-12-20T13:51:00+00:00/METAR/0"}},
    {"type": "event", "product": "metar", "station": "EGLC", "seq": 37, "boot_id": "3f9a1c2b7d4e5f60",
     "data": {"icao": "EGLC", "obs_time": "2026-12-20T14:20:00+00:00", "versions": "2026-12-20T14:20:00+00:00/METAR/0"}},
    {"type": "event", "product": "metar", "station": "KATL", "seq": None, "boot_id": "3f9a1c2b7d4e5f60",
     "data": {"icao": "KATL", "obs_time": "2026-12-20T14:52:00+00:00", "versions": "2026-12-20T14:52:00+00:00/METAR/0"}},
]
NDJSON = ("\n".join(json.dumps(line) for line in LINES) + "\n").encode()


class Server:
    """A threaded HTTP server: ``routes[path](handler) -> (status, headers, body)``; every request is recorded."""

    def __init__(self, routes: dict):
        self.routes = routes
        self.seen: list[dict] = []
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"  # websockets reads only HTTP/1.1 handshake answers

            def _answer(self, head: bool) -> None:
                parts = urllib.parse.urlsplit(self.path)
                outer.seen.append({"path": parts.path, "query": urllib.parse.parse_qs(parts.query),
                                   "headers": dict(self.headers.items()), "method": self.command})
                route = outer.routes.get(parts.path)
                status, headers, body = route(self) if route else (404, {"Content-Type": "text/plain"}, b"not found")
                if isinstance(body, (dict, list)):
                    body = json.dumps(body).encode()
                    headers = {"Content-Type": "application/json", **headers}
                self.send_response(status)
                for key, value in headers.items():
                    self.send_header(key, value)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if not head and status != 304:
                    self.wfile.write(body)

            def do_GET(self):  # noqa: N802
                self._answer(False)

            def do_HEAD(self):  # noqa: N802
                self._answer(True)

            def log_message(self, *args):
                pass

        self.httpd = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.httpd.server_address[1]}"
        threading.Thread(target=self.httpd.serve_forever, daemon=True).start()

    def close(self) -> None:
        self.httpd.shutdown()
        self.httpd.server_close()

    def last(self, path: str) -> dict:
        return [r for r in self.seen if r["path"] == path][-1]


def observations(handler):
    if handler.headers.get("If-None-Match") in ('W/"abc"', '"abc"'):
        return 304, {"ETag": 'W/"abc"'}, b""
    return 200, {"ETag": 'W/"abc"', "X-Mobs-Generated-At": "2026-12-21T23:00:00Z", "X-Mobs-Snapshot-Age": "75"}, \
        {"schema": "mobs.snapshot.observations.v1", "stations": {"KNYC": {"metar": None}}}


def history_day(handler):
    if "gzip" in (handler.headers.get("Accept-Encoding") or ""):
        return 200, {"Content-Type": "application/x-ndjson; charset=utf-8", "Content-Encoding": "gzip",
                     "ETag": '"day-gz"'}, gzip.compress(NDJSON)
    return 200, {"Content-Type": "application/x-ndjson; charset=utf-8", "ETag": '"day"'}, NDJSON


ROUTES = {
    "/v1/snapshots/observations.json": observations,
    "/v1/snapshots/forecasts.json": lambda h: (503, {"Retry-After": "5"}, {"error": "snapshot_not_ready",
                                                                          "message": "not built yet", "retry_after_s": 5}),
    "/v1/history": lambda h: (200, {"ETag": '"idx"'}, {"products": {"metar": {"days": []}}}),
    "/v1/history/metar/2026-12-20.ndjson": history_day,
    "/v1/history/forecast/2026-12-20.ndjson": lambda h: (200, {}, b""),
    "/v1/history/metar/2026-12-14.ndjson": lambda h: (403, {}, {
        "error": "history_not_in_plan", "message": "Trial history covers the last 7 UTC days.", "plan": "trial",
        "days": 7, "oldest": "2026-12-15", "upgrade_url": "https://mobs.ws/pricing"}),
    "/v1/history/datis/2026-12-20.ndjson": lambda h: (403, {}, {
        "error": "not_in_plan", "message": "Snapshot files and history aren't included for this key.", "plan": "sandbox"}),
    "/v1/metar/latest": lambda h: (403, {}, {
        "error": "snapshot_only", "message": "Trial includes the snapshot files and 7-day history files.",
        "plan": "trial", "snapshots": ["/v1/snapshots/observations.json", "/v1/snapshots/forecasts.json"],
        "history": "/v1/history", "upgrade_url": "https://mobs.ws/pricing"}),
    "/v1/metar": lambda h: (200, {}, {"data": []}),
    "/v1/metar/latency": lambda h: (200, {}, {"data": []}),
    "/v1/metar/KNYC": lambda h: (200, {}, {"channel": "mobs.metar.knyc", "icao": "KNYC", "data": None}),
    "/v1/dsm/KATL": lambda h: (200, {}, {"icao": "KATL", "data": None}),
    "/v1/metar/KNYC/latency": lambda h: (200, {}, {"icao": "KNYC"}),
    "/v1/datis": lambda h: (403, {}, {"error": "plan_required", "message": "Start Trial, Core or Core+ at /pricing.",
                                      "plan": "none", "upgrade_url": "https://mobs.ws/pricing"}),
    "/v1/datis/latest": lambda h: (429, {"Retry-After": "12"}, {"error": "rate_limited", "message": "slow down",
                                                                "retry_after_s": 12}),
    "/v1/datis/history": lambda h: (200, {}, {"data": []}),
    "/v1/forecast/latest": lambda h: (200, {}, {"data": []}),
    "/v1/forecast/KSEA": lambda h: (200, {}, {"data": []}),
    "/v1/forecast/KSEA/runs": lambda h: (200, {}, {"runs": []}),
    "/v1/forecast/runs": lambda h: (200, {"ETag": 'W/"runs"'}, {"models": {}}),
    "/v1/platforms": lambda h: (200, {}, {"platforms": []}),
    "/v1/platforms/kalshi": lambda h: (200, {}, {"name": "kalshi"}),
    "/v1/health": lambda h: (200, {"ETag": '"h"'}, {"state": "ok"}),
    "/v1/health/history": lambda h: (200, {}, {"days": 7}),
    "/v1/status": lambda h: (200, {}, {"state": "ok"}),
    "/v1/stations": lambda h: (200, {}, [{"icao": "KNYC"}]),
    "/v1/latest": lambda h: (410, {}, {"error": "gone", "message": "retired"}),
    "/v1/health/bad": lambda h: (400, {"Content-Type": "text/plain"}, b"days must be 7, 30, 90 or 180"),
    "/hop": lambda h: (302, {"Location": "/v1/status"}, b""),
}


@pytest.fixture()
def server():
    srv = Server(ROUTES)
    yield srv
    srv.close()


def test_snapshot_files_with_etags(server):
    rest = MobsREST(TOKEN, base_url=server.url)
    first = rest.snapshot_observations()
    assert first.status == 200 and first.data["schema"] == "mobs.snapshot.observations.v1"
    assert first.etag == 'W/"abc"' and first.generated_at == "2026-12-21T23:00:00Z" and first.snapshot_age_s == 75.0
    again = rest.snapshot_observations(etag=first.etag)
    assert again.not_modified and again.status == 304 and again.data is None and again.etag == 'W/"abc"'
    assert server.last("/v1/snapshots/observations.json")["headers"]["If-None-Match"] == 'W/"abc"'
    head = rest.request("/v1/snapshots/observations.json", head=True)
    assert head.status == 200 and head.data is None and server.seen[-1]["method"] == "HEAD"
    with pytest.raises(MobsHTTPError) as info:
        rest.snapshot_forecasts()
    assert info.value.status == 503 and info.value.code == "snapshot_not_ready" and info.value.retry_after_s == 5.0


def test_history_index_and_day_files(server):
    rest = MobsREST(TOKEN, base_url=server.url)
    index = rest.history_index()
    assert index.etag == '"idx"' and "metar" in index.data["products"]
    day = rest.history_day("metar", "2026-12-20")
    assert day.etag == '"day-gz"' and server.last("/v1/history/metar/2026-12-20.ndjson")["headers"]["Accept-Encoding"] == "gzip"
    assert day.records == LINES  # arrival order kept, never sorted by seq
    assert {r["boot_id"] for r in day.records} == {"7c41d09e2b5a6f13", "3f9a1c2b7d4e5f60"}
    assert list(rest.iter_history_day("metar", "2026-12-20", stations=["knyc", "EGLC"])) == LINES
    assert server.last("/v1/history/metar/2026-12-20.ndjson")["query"] == {"stations": ["KNYC,EGLC"]}
    import datetime

    empty = rest.history_day("forecast", datetime.date(2026, 12, 20), models=["gfs", "hrrr"])
    assert empty.records == [] and server.last("/v1/history/forecast/2026-12-20.ndjson")["query"] == {"models": ["gfs,hrrr"]}
    with pytest.raises(PlanError) as info:
        rest.history_day("metar", "2026-12-14")
    error = info.value
    assert error.code == "history_not_in_plan" and error.days == 7 and error.oldest == "2026-12-15"
    assert error.plan == "trial" and error.upgrade_url == "https://mobs.ws/pricing"
    with pytest.raises(PlanError) as info:
        rest.history_day("datis", "2026-12-20")
    assert info.value.code == "not_in_plan" and info.value.plan == "sandbox"
    for bad in (dict(product="metar", day="2026-12-20", models=["gfs"]), dict(product="metar", day="20-12-2026"),
                dict(product="metar", day="2026-12-20", stations=[f"K{i:03d}" for i in range(101)]),
                dict(product="../x", day="2026-12-20")):
        with pytest.raises(ValueError):
            rest.history_day(bad.pop("product"), bad.pop("day"), **bad)


def test_rest_routes_send_the_right_queries(server):
    rest = MobsREST(TOKEN, base_url=server.url)
    assert rest.metar(["knyc", "KLGA", "knyc"]) == {"data": []}
    assert server.last("/v1/metar")["query"] == {"airports": ["KNYC,KLGA"]}
    rest.metar_latency()
    assert server.last("/v1/metar/latency")["query"] == {}
    assert rest.station("metar", "knyc")["icao"] == "KNYC" and rest.station("dsm", "KATL")["icao"] == "KATL"
    assert rest.station_latency("knyc") == {"icao": "KNYC"}
    rest.datis_history("klga", type="arr", hours=6)
    assert server.last("/v1/datis/history")["query"] == {"airport": ["KLGA"], "type": ["arr"], "hours": ["6"]}
    rest.forecast_latest(platform="polymarket_us", models=["gfs"], detail="hourly")
    assert server.last("/v1/forecast/latest")["query"] == {"platform": ["polymarket-us"], "models": ["gfs"],
                                                           "detail": ["hourly"]}
    rest.forecast_station("ksea", models=["hrrr"])
    rest.forecast_history("KSEA", model="gfs", limit=5, before="2026-12-13T18:00:00Z")
    assert server.last("/v1/forecast/KSEA/runs")["query"] == {"model": ["gfs"], "limit": ["5"],
                                                              "before": ["2026-12-13T18:00:00Z"]}
    assert rest.forecast_runs().etag == 'W/"runs"' and rest.health().data == {"state": "ok"}
    assert rest.health_history(30).data == {"days": 7} and server.last("/v1/health/history")["query"] == {"days": ["30"]}
    assert rest.status() == {"state": "ok"} and rest.stations() == [{"icao": "KNYC"}]
    assert rest.platforms() == {"platforms": []} and rest.platforms("kalshi") == {"name": "kalshi"}
    for call in (lambda: rest.metar([]), lambda: rest.metar([f"K{i:03d}" for i in range(101)]),
                 lambda: rest.station("forecast", "KNYC"), lambda: rest.health_history(5),
                 lambda: rest.datis(["KLGA"], types=["atis"]), lambda: rest.forecast_latest(),
                 lambda: rest.forecast_latest(["KSEA"], platform="kalshi"), lambda: rest.metar_latest(["KNYC"], fields="x"),
                 lambda: rest.forecast_history("KSEA", limit=0), lambda: rest.datis_history("KLGA", hours=0)):
        with pytest.raises(ValueError):
            call()


def test_plan_and_rate_errors_are_typed(server):
    rest = MobsREST(TOKEN, base_url=server.url)
    with pytest.raises(PlanError) as info:
        rest.metar_latest(["KNYC"])
    trial = info.value
    assert trial.status == 403 and trial.code == "snapshot_only" and trial.plan == "trial"
    assert trial.snapshots == ["/v1/snapshots/observations.json", "/v1/snapshots/forecasts.json"]
    assert trial.history == "/v1/history" and isinstance(trial, MobsHTTPError)
    with pytest.raises(PlanError) as info:
        rest.datis(["KLGA"])
    assert info.value.code == "plan_required" and info.value.plan == "none"
    with pytest.raises(RateLimitedError) as info:
        rest.datis_latest(["KLGA"], types="arr")
    assert info.value.retry_after_s == 12.0 and server.last("/v1/datis/latest")["query"]["types"] == ["arr"]
    with pytest.raises(RetiredError) as info:
        rest.request("/v1/latest")
    assert info.value.status == 410 and "/v1/latest" in mobs_ws.RETIRED_ROUTES
    with pytest.raises(MobsHTTPError) as info:
        rest.request("/v1/health/bad")
    assert info.value.status == 400 and info.value.code is None and "days must be" in str(info.value)
    assert type(http_error(403, {"error": "key_limit"})) is PlanError
    assert type(http_error(403, {"error": "forbidden"})) is MobsHTTPError


def test_the_key_is_a_header_only_and_never_follows_a_redirect(server, monkeypatch):
    rest = MobsREST(TOKEN, base_url=server.url)
    rest.request("/hop")
    hop, landed = server.last("/hop"), server.last("/v1/status")
    assert hop["headers"]["Authorization"] == f"Bearer {TOKEN}" and "Authorization" not in landed["headers"]
    rest.stations()
    rest.platforms()
    assert "Authorization" not in server.last("/v1/stations")["headers"]  # public routes send no key
    assert "Authorization" not in server.last("/v1/platforms")["headers"]
    for request in server.seen:
        assert TOKEN not in json.dumps(request["query"]) and request["headers"]["User-Agent"].startswith("mobs-ws/0.23.0")
    assert TOKEN not in repr(rest)
    monkeypatch.setenv("MOBS_TOKEN", "from-env")
    MobsREST(base_url=server.url).status()
    assert server.last("/v1/status")["headers"]["Authorization"] == "Bearer from-env"
    monkeypatch.delenv("MOBS_TOKEN")
    MobsREST(base_url=server.url).status()
    assert "Authorization" not in server.last("/v1/status")["headers"]
    assert MobsREST(base_url="wss://mobs.ws/v2/ws").base_url == "https://mobs.ws"
    with pytest.raises(ValueError):
        MobsREST(base_url="mobs.ws")


def test_request_paths_cannot_leave_the_base_url(server, monkeypatch):
    rest = MobsREST(TOKEN, base_url=server.url)
    opened: list[str] = []

    def no_network(request, *a, **k):  # a bad path must fail before anything is sent anywhere
        opened.append(request.full_url)
        raise AssertionError(f"request sent to {request.full_url}")

    monkeypatch.setattr(urllib.request, "urlopen", no_network)
    for bad in (".evil.example/x", "@evil.example/x", "//evil.example/x", "///evil.example/x", "/\\evil.example/x",
                "\\\\evil.example/x", "\\/evil.example/x", "/\t/evil.example/x", "/\n/evil.example/x", "/ x",
                "evil.example/x", "https://evil.example/x", "", None, b"/v1/status"):
        with pytest.raises(ValueError):
            rest.request(bad)
    assert opened == []
    monkeypatch.undo()
    assert rest.request("/v1/status").data == {"state": "ok"} and rest.request("/v1/status", head=True).status == 200
    assert server.seen and all(r["path"] == "/v1/status" for r in server.seen)


# ---- the mobs-ws command -----------------------------------------------------------------------------------------


def test_the_command_uses_v2_and_points_a_legacy_key_at_v1(monkeypatch):
    sandbox = {"error": "websocket_not_in_plan", "message": "This key uses the legacy WebSocket at /v1/ws/metar.",
               "plan": "sandbox", "legacy_ws": "/v1/ws/metar"}
    srv = Server({"/v2/ws": lambda h: (403, {}, sandbox)})
    monkeypatch.setenv("MOBS_TOKEN", TOKEN)
    monkeypatch.delenv("MOBS_V2_URL", raising=False)
    try:
        with pytest.raises(SystemExit) as info:
            cli.main(["--url", srv.url.replace("http", "ws") + "/v2/ws", "--stations", "KNYC"])
    finally:
        srv.close()
    message = str(info.value.code)
    assert "websocket_not_in_plan" in message and TOKEN not in message
    assert message.count("MetarClient") == 1 and message.count("--v1") == 1  # the pointer is printed once
    assert "mobs-ws --v1 --airports <ICAO,...>" in message  # --v1 alone would stream KNYC/KLGA
    assert sandbox["message"] in message  # the server's own text is kept
    assert srv.seen[0]["path"] == "/v2/ws" and srv.seen[0]["headers"]["Authorization"] == f"Bearer {TOKEN}"


@pytest.mark.parametrize("body", [
    {"error": "websocket_not_in_plan",
     "message": "Trial uses the snapshot files. Poll GET /v1/snapshots/observations.json or GET "
                "/v1/snapshots/forecasts.json with your API key, or upgrade to Core for the WebSocket.",
     "plan": "trial", "snapshots": ["/v1/snapshots/observations.json", "/v1/snapshots/forecasts.json"],
     "history": "/v1/history", "upgrade_url": "https://mobs.ws/pricing"},
    {"error": "plan_required", "message": "Start Trial, Core or Core+ at /pricing.", "plan": "none",
     "upgrade_url": "https://mobs.ws/pricing"},
])
def test_the_command_never_points_trial_or_no_plan_at_v1(monkeypatch, body):
    srv = Server({"/v2/ws": lambda h: (403, {}, body)})
    monkeypatch.setenv("MOBS_TOKEN", TOKEN)
    monkeypatch.delenv("MOBS_V2_URL", raising=False)
    try:
        with pytest.raises(SystemExit) as info:
            cli.main(["--url", srv.url.replace("http", "ws") + "/v2/ws", "--stations", "KNYC"])
    finally:
        srv.close()
    message = str(info.value.code)
    assert body["error"] in message and body["message"] in message and "Plans: https://mobs.ws/pricing" in message
    assert "MetarClient" not in message and "--v1" not in message


SANDBOX_FRAME = {"type": "error", "code": "websocket_not_in_plan", "message": "This key uses the legacy WebSocket at "
                 "/v1/ws/metar.", "plan": "sandbox", "legacy_ws": "/v1/ws/metar"}


def _sandbox_4403():
    out = v2mod._Outcome()
    out.close_code, out.access_error = 4403, SANDBOX_FRAME
    return v2mod.MobsClient(token=TOKEN, url="ws://127.0.0.1:1/v2/ws")._next_step(out)


@pytest.mark.parametrize("make_error", [
    _sandbox_4403,  # the plan became Sandbox while connected: error frame, then 4403
    # a MobsRefusedError built elsewhere with the server's text only: the command line adds the pointer itself
    lambda: mobs_ws.MobsRefusedError(SANDBOX_FRAME["message"], status=403, code="websocket_not_in_plan",
                                     body={"error": "websocket_not_in_plan", **SANDBOX_FRAME}),
])
def test_the_command_prints_the_v1_pointer_once_for_any_sandbox_refusal(monkeypatch, make_error):
    error = make_error()
    assert error.is_legacy_key

    class FakeV2:
        def __init__(self, *_a, **_k):
            self.on_hello = None

        async def run_forever(self):
            raise error

    monkeypatch.setattr(cli, "MobsClient", FakeV2)
    monkeypatch.setenv("MOBS_TOKEN", TOKEN)
    monkeypatch.delenv("MOBS_WS_URL", raising=False)
    with pytest.raises(SystemExit) as info:
        cli.main(["--stations", "KNYC"])
    message = str(info.value.code)
    assert message.count("MetarClient") == 1 and message.count("--v1") == 1 and SANDBOX_FRAME["message"] in message
    assert "mobs-ws --v1 --airports <ICAO,...>" in message


def test_the_command_runs_the_legacy_client_only_with_v1(monkeypatch):
    made: list[dict] = []

    class FakeLegacy:
        def __init__(self, airports, **kw):
            made.append({"airports": airports, **kw})
            self.last_refusal = None
            self.last_error = None

        async def run_forever(self):
            return None

    def no_v2(*_a, **_k):
        raise AssertionError("the v2 client must not start with --v1")

    monkeypatch.setattr(cli, "MetarClient", FakeLegacy)
    monkeypatch.setattr(cli, "MobsClient", no_v2)
    monkeypatch.setenv("MOBS_TOKEN", TOKEN)
    monkeypatch.delenv("MOBS_WS_URL", raising=False)
    cli.main(["--v1", "--airports", "KNYC,KLGA"])
    assert made[0]["airports"] == ["KNYC", "KLGA"] and made[0]["url"] == "wss://mobs.ws/v1/ws/metar"
    cli.main(["--v1"])
    assert made[1]["airports"] == ["KNYC", "KLGA"]
    with pytest.raises(SystemExit):
        cli.main(["--stations", "NOT A STATION"])
    with pytest.raises(SystemExit) as info:  # a 0.22 command line is not moved to /v2/ws silently
        cli.main(["--airports", "KNYC"])
    assert "--v1" in str(info.value.code)


def _fake_clients(monkeypatch) -> tuple[list[dict], list[dict]]:
    legacy: list[dict] = []
    v2: list[dict] = []

    class FakeLegacy:
        def __init__(self, airports, **kw):
            legacy.append({"airports": airports, **kw})
            self.last_refusal = None
            self.last_error = None

        async def run_forever(self):
            return None

    class FakeV2:
        def __init__(self, *a, **kw):
            v2.append(kw)
            self.on_hello = None

        async def run_forever(self):
            return None

    monkeypatch.setattr(cli, "MetarClient", FakeLegacy)
    monkeypatch.setattr(cli, "MobsClient", FakeV2)
    monkeypatch.setenv("MOBS_TOKEN", TOKEN)
    for name in ("MOBS_WS_URL", "MOBS_V2_URL"):
        monkeypatch.delenv(name, raising=False)
    return legacy, v2


@pytest.mark.parametrize("extra, named", [
    (["--stations", "KORD"], ["--stations"]),
    (["--products", "metar"], ["--products"]),
    (["--stations", "us"], ["--stations"]),  # the v2 default, given explicitly, is still refused
    (["--rules", '[{"stations": "us", "products": ["metar"]}]'], ["--rules"]),
    (["--no-snapshot"], ["--no-snapshot"]),
    (["--airports", "KORD", "--stations", "KORD", "--products", "hf", "--no-snapshot"],
     ["--stations", "--products", "--no-snapshot"]),
])
def test_v1_refuses_the_v2_options_instead_of_dropping_them(monkeypatch, extra, named):
    legacy, v2 = _fake_clients(monkeypatch)
    with pytest.raises(SystemExit) as info:
        cli.main(["--v1", *extra])
    message = str(info.value.code)
    assert all(option in message for option in named) and "mobs-ws --v1 --airports <ICAO,...>" in message
    assert legacy == [] and v2 == [] and TOKEN not in message  # no socket of either kind was started


def test_the_v2_defaults_apply_only_when_the_options_are_not_given(monkeypatch):
    legacy, v2 = _fake_clients(monkeypatch)
    cli.main([])
    assert v2[0]["stations"] == "us" and v2[0]["products"] == ["metar"] and v2[0]["snapshot"] is True
    assert v2[0]["url"] == "wss://mobs.ws/v2/ws"
    cli.main(["--stations", "KORD", "--products", "hf"])
    assert v2[1]["stations"] == ["KORD"] and v2[1]["products"] == ["hf"]
    cli.main(["--v1", "--airports", "KORD"])
    cli.main(["--v1"])
    assert [made["airports"] for made in legacy] == [["KORD"], ["KNYC", "KLGA"]]


def test_mobs_ws_url_without_v1_is_not_moved_to_v2(monkeypatch):
    legacy, v2 = _fake_clients(monkeypatch)
    monkeypatch.setenv("MOBS_WS_URL", "ws://127.0.0.1:9/v1/ws/metar")
    for argv in ([], ["--stations", "KNYC"]):
        with pytest.raises(SystemExit) as info:
            cli.main(argv)
        message = str(info.value.code)
        assert "MOBS_WS_URL" in message and "--v1" in message and "MOBS_V2_URL" in message and TOKEN not in message
    assert v2 == [] and legacy == []
    cli.main(["--v1", "--airports", "KNYC"])  # --v1 keeps using it
    assert legacy[0]["url"] == "ws://127.0.0.1:9/v1/ws/metar"
    cli.main(["--url", "ws://127.0.0.1:9/v2/ws"])  # an explicit v2 address wins
    assert v2[0]["url"] == "ws://127.0.0.1:9/v2/ws"
    monkeypatch.setenv("MOBS_V2_URL", "ws://127.0.0.1:8/v2/ws")
    cli.main([])
    assert v2[1]["url"] == "ws://127.0.0.1:8/v2/ws"
