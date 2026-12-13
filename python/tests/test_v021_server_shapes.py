"""The SDK against what the server really sends.

tests/fixtures/forecast_server.json holds frames and REST bodies captured from the server's own code (mobs main,
v0.55.138) for synthetic worker output, for all three models, a plans v2 Platform key, a plain file token and a
grant with a shorter history. They pin the SDK to that snapshot of the server (it is not regenerated, and a later server change is only seen when the fixture is recaptured from a newer main).
No network: REST goes to a local server that answers with the captured bodies.
"""
from __future__ import annotations

import json
import re
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

from mobs_ws import ForecastDay, ForecastRecord, MetarClient, MobsHTTPError, forecast, forecast_history, forecast_runs
from mobs_ws.client import ForecastGrid, ForecastHour, _is_forecast_error

HERE = Path(__file__).resolve().parent
DOC = json.loads((HERE / "fixtures" / "forecast_server.json").read_text(encoding="utf-8"))
WS, REST, ERRORS = DOC["ws"], DOC["rest"], DOC["rest_errors"]
MODELS = ("gfs", "ecmwf", "icon")

RECORD_KEYS = ["station", "model", "source", "run_time", "receipt_time", "run_age_s", "revision", "supersedes", "change",
               "horizon_h", "grid", "days", "hourly", "attribution"]
DAY_KEYS = ["date", "basis", "tmax_c", "tmax_f", "tmax_sampled_c", "tmin_c", "tmin_f", "tmin_sampled_c", "step_h",
            "samples", "day_complete"]
GRID_KEYS = ["lat", "lon", "km", "interp", "station_elev_m", "model_elev_m"]
HOUR_KEYS = ["time", "temp_c", "temp_f", "dewpoint_c", "dewpoint_f"]


def records():
    for frame in WS.values():
        if isinstance(frame, dict) and frame.get("type") == "new_forecast_arrived":
            yield from frame["data"]
    for name in ("latest_daily", "latest_hourly_one_model", "latest_platform_kalshi"):
        yield from REST[name]["data"]


# ---- the record, field for field ------------------------------------------------------------------------


def test_every_captured_record_has_exactly_the_fields_the_sdk_types_know():
    seen = list(records())
    assert len(seen) >= 10
    assert {r["model"] for r in seen} == set(MODELS)
    for raw in seen:
        assert list(raw) == RECORD_KEYS, raw["model"]
        assert list(raw["grid"]) == GRID_KEYS
        assert raw["days"] and all(list(d) == DAY_KEYS for d in raw["days"])
        assert raw["hourly"] is None or all(list(h) == HOUR_KEYS for h in raw["hourly"])
        record = ForecastRecord.from_dict(raw)
        assert record.to_dict() == raw  # nothing is lost or renamed on the way through the types
        assert isinstance(record.grid, ForecastGrid) and all(isinstance(d, ForecastDay) for d in record.days)
        assert record.hourly is None or all(isinstance(h, ForecastHour) for h in record.hourly)
        assert record.change == "new_run" and record.run_time.endswith("Z") and record.run_age_s >= 0
        assert isinstance(record.revision, int) and record.revision >= 1


def test_the_three_models_and_their_grids_and_sources():
    by_model = {r["model"]: r for r in records()}
    assert by_model["gfs"]["grid"]["interp"] == "bilinear" and by_model["ecmwf"]["grid"]["interp"] == "bilinear"
    assert by_model["icon"]["grid"]["interp"] == "idw3"
    assert by_model["ecmwf"]["source"] == "ecmwf" and by_model["icon"]["source"] == "dwd" and by_model["gfs"]["source"] == "aws"
    assert "CC BY 4.0" in by_model["ecmwf"]["attribution"] and "CC BY 4.0" in by_model["icon"]["attribution"]
    for raw in by_model.values():
        assert all(isinstance(raw["days"][0][k], str) for k in ("tmax_c", "tmax_f", "tmin_c", "tmin_f"))  # strings, as sent


def test_hourly_is_only_there_when_asked_for():
    assert all(r["hourly"] is None for r in REST["latest_daily"]["data"])
    hourly = REST["latest_hourly_one_model"]["data"][0]
    assert hourly["model"] == "icon" and hourly["hourly"]
    assert ForecastRecord.from_dict(hourly).hourly[0].temp_f is not None


# ---- WebSocket frames through a client ------------------------------------------------------------------


def test_a_client_fed_the_real_frames_holds_the_newest_run_per_station_and_model():
    c = MetarClient(["KNYC"], token="t", url="wss://mobs.ws/v1/ws/metar")
    got, runs = [], []
    c.on_forecast, c.on_forecast_run = got.append, runs.append
    c.handle_frame(WS["subscription_updated_with_forecasts"])
    assert c.held_forecast == ["KNYC"] and c.held_fcst_models == list(MODELS) and c.held_fcst_detail == "hourly"
    for model in MODELS:  # the snapshot first, then the live run, then the marker, as the server sends them
        c.handle_frame(WS[f"snapshot_{model}_hourly"])
        c.handle_frame(WS[f"live_{model}_hourly"])
        c.handle_frame(WS[f"run_ready_{model}"])
        c.handle_frame(WS[f"live_{model}_hourly"])  # a repeat is ignored
    assert len(got) == 6 and len(runs) == 3
    assert sorted(c.forecast_latest) == [("KNYC", m) for m in sorted(MODELS)]
    for model in MODELS:
        live = WS[f"live_{model}_hourly"]["data"][0]
        assert c.forecast_latest[("KNYC", model)] == live and live["revision"] > WS[f"snapshot_{model}_hourly"]["data"][0]["revision"]
        assert c.forecast_runs[model]["run_time"] == live["run_time"]
    assert c.seq is None  # forecast frames never touch seq
    assert c.last_forecast_error is None


# ---- WebSocket refusals ---------------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["error_not_in_plan_station", "error_invalid_airports", "error_airport_limit",
                                  "error_not_live"])
def test_forecast_refusals_are_told_apart_by_their_channels_or_reason(name):
    frame = WS[name]
    assert _is_forecast_error(frame)
    assert frame["channels"] and all(item.startswith("mobs.fcst.") for item in frame["channels"])


def test_a_bad_option_is_not_a_forecast_refusal_and_has_no_channels():
    frame = WS["error_bad_request_model"]
    assert frame["code"] == "bad_request" and "channels" not in frame and not _is_forecast_error(frame)
    assert "this build serves" in frame["message"]
    c = MetarClient(["KNYC"], token="t", url="wss://mobs.ws/v1/ws/metar")
    c.handle_frame(frame)
    assert c.last_error == frame and c.last_forecast_error is None


def test_refusals_from_the_real_server_drop_or_park_names_as_documented():
    c = MetarClient(["KNYC"], token="t", url="wss://mobs.ws/v1/ws/metar", forecasts=["KNYC", "ZZZZ", "CYYZ"])
    c._session_open = True
    c.handle_frame(WS["error_invalid_airports"])  # no forecast for ZZZZ: dropped for good
    assert c.forecast_dropped == ["mobs.fcst.zzzz"] and "mobs.fcst.zzzz" not in c.forecasts
    c.handle_frame(WS["error_not_in_plan_station"])  # outside the plan's platform: kept, sent last
    assert "mobs.fcst.cyyz" in c.forecasts and c._forecast_refused == {"mobs.fcst.cyyz"}
    bodies = c.forecast_reconnect_bodies()
    assert bodies[-1] == {"action": "subscribe", "channels": ["mobs.fcst.cyyz"]}
    c2 = MetarClient(["KNYC"], token="t", url="wss://mobs.ws/v1/ws/metar", forecasts=["KNYC", "CYYZ"])
    c2._session_open = True
    c2.handle_frame(WS["error_airport_limit"])  # over the allowance: both parked, the frame applied nothing
    assert c2._forecast_refused == set(WS["error_airport_limit"]["channels"]) and c2.forecast_dropped == []


def test_not_live_is_soft_and_leaves_the_subscription_alone():
    c = MetarClient(["KNYC"], token="t", url="wss://mobs.ws/v1/ws/metar", forecasts=["KNYC"])
    c._session_open = True
    c.handle_frame(WS["error_not_live"])
    assert c.last_forecast_error["reason"] == "forecasts_not_live" and c.forecasts == ["mobs.fcst.knyc"]
    assert c.forecast_dropped == [] and c._forecast_refused == set()


# ---- REST through the helpers ---------------------------------------------------------------------------

ROUTES = {  # the query keys the server accepts (an unknown key is a 422 there)
    "/v1/forecast/latest": {"airports", "platform", "models", "detail"},
    "/v1/forecast/runs": set(),
}


class Server(BaseHTTPRequestHandler):
    seen: list[tuple[str, dict, dict]] = []
    answer: tuple[int, dict] = (200, {})

    def do_GET(self):  # noqa: N802
        parts = urllib.parse.urlsplit(self.path)
        query = {k: v[0] for k, v in urllib.parse.parse_qs(parts.query).items()}
        Server.seen.append((parts.path, query, dict(self.headers)))
        status, body = Server.answer
        raw = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def log_message(self, *args):
        pass


@pytest.fixture
def server():
    httpd = HTTPServer(("127.0.0.1", 0), Server)
    thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    thread.start()
    Server.seen = []
    yield f"http://127.0.0.1:{httpd.server_address[1]}"
    httpd.shutdown()
    httpd.server_close()


def test_forecast_returns_typed_records_and_asks_with_keys_the_server_accepts(server):
    Server.answer = (200, REST["latest_daily"])
    out = forecast(server, "key", ["KNYC", "CYYZ"], models=["gfs", "ecmwf", "icon"], detail="daily")
    assert [r.to_dict() for r in out] == REST["latest_daily"]["data"] and all(isinstance(r, ForecastRecord) for r in out)
    path, query, headers = Server.seen[0]
    assert path == "/v1/forecast/latest" and set(query) <= ROUTES[path]
    assert query == {"airports": "KNYC,CYYZ", "models": "gfs,ecmwf,icon", "detail": "daily"}
    assert headers.get("Authorization") == "Bearer key" and "token" not in query
    Server.answer = (200, REST["latest_platform_kalshi"])
    forecast(server, "key", platform="kalshi", models=["gfs"])
    path, query, _ = Server.seen[1]
    assert set(query) <= ROUTES[path] and query["platform"] == "kalshi" and "airports" not in query


def test_history_body_is_returned_whole_and_its_days_parse_as_forecast_days(server):
    Server.answer = (200, REST["history_ecmwf"])
    body = forecast_history(server, "key", "knyc", model="ecmwf", limit=5)
    assert body == REST["history_ecmwf"] and body["station"] == "KNYC" and body["model"] == "ecmwf"
    path, query, _ = Server.seen[0]
    assert path == "/v1/forecast/KNYC/runs" and query == {"model": "ecmwf", "limit": "5"}
    runs = body["runs"]
    assert runs and [r["run_time"] for r in runs] == sorted((r["run_time"] for r in runs), reverse=True)  # newest first
    for run in runs:
        assert set(run) == {"run_time", "receipt_time", "revision", "days"}
        for raw in run["days"]:  # a history day has the daily highs and lows only
            day = ForecastDay.from_dict(raw)
            assert day.tmax_c is not None and day.tmin_f is not None and day.tmax_sampled_c is None and day.step_h is None
            assert set(raw) == {"date", "basis", "tmax_c", "tmax_f", "tmin_c", "tmin_f", "day_complete"}


def test_history_depth_per_grant_is_the_servers_and_the_docs_say_so():
    depth = REST["history_depth_runs"]  # a hand-written summary of the captured history lengths, not a server body; a run 9 days old and two recent ones: a 7 day grant cannot see the first
    assert depth == {"platform_7_days": 2, "file_token_30_days": 3, "other_grant_7_days": 2}
    text = (HERE.parent / "README.md").read_text(encoding="utf-8")
    phrase = "Sandbox and Platform 7 days, Pro and plain file tokens 30 days, other grants 7 days"
    for where in (text, (HERE.parent.parent / "CHANGELOG.md").read_text(encoding="utf-8"), forecast_history.__doc__.replace("\n", " ")):
        assert phrase in " ".join(where.split())


def test_runs_keyless_and_full(server):
    Server.answer = (200, REST["runs_keyless"])
    body = forecast_runs(server)
    assert set(body["models"]) == set(MODELS) and all(set(v) == {"state"} for v in body["models"].values())
    assert "Authorization" not in Server.seen[0][2] and Server.seen[0][0] == "/v1/forecast/runs"
    Server.answer = (200, REST["runs_full"])
    full = forecast_runs(server, "key")
    assert all({"state", "run_time", "receipt_time", "run_age_s", "stations", "next_run_due"} == set(v) for v in full["models"].values())
    assert Server.seen[1][2].get("Authorization") == "Bearer key"


@pytest.mark.parametrize("name", sorted(ERRORS))
def test_every_captured_rest_error_is_a_mobs_http_error_with_status_and_code(server, name):
    status, body = ERRORS[name]["status"], ERRORS[name]["body"]
    Server.answer = (status, body)
    with pytest.raises(MobsHTTPError) as exc:
        forecast(server, "key", ["KNYC"])
    assert exc.value.status == status and exc.value.code == body["error"] and exc.value.body == body
    assert body["error"] in {"bad_request", "invalid_airports", "unknown_platform", "not_in_plan", "airport_limit",
                             "unauthorized", "unavailable"}
    if name == "not_live":
        assert body["reason"] == "forecasts_not_live" and body["retry_after_s"] == 300


# ---- the strings the docs promise -----------------------------------------------------------------------


def test_fixture_and_docs_carry_no_banned_words():
    text = json.dumps(DOC) + (HERE.parent / "README.md").read_text(encoding="utf-8") + (HERE.parent.parent / "CHANGELOG.md").read_text(encoding="utf-8")
    for word in ("de" + "layed", "metar" + ".ws", "coming " + "soon"):
        assert word not in text.lower()
    assert not re.search(r"\$\s?\d", text)  # no dollar amounts
    agencies = re.compile(r"\b(?:N" + "WS|NO" + "AA|NC" + "EP|DW" + "D)\b")  # case-sensitive; lower-case model ids are wire values
    assert not agencies.findall(text)
