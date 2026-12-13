"""Python SDK 0.21.0: forecast types, forecast subscribe frames, forecast frames and the REST helpers.
No MOBS server needed (one test runs a local websockets server)."""
from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path

import pytest
from websockets.asyncio.server import serve

import mobs_ws
from mobs_ws import (
    ForecastDay,
    ForecastRecord,
    MetarClient,
    MobsHTTPError,
    forecast,
    forecast_channel,
    forecast_history,
    forecast_runs,
    forecast_url,
    merge_forecast,
)

ROOT = Path(__file__).resolve().parent.parent
URL = "wss://mobs.ws/v1/ws/metar"


def day(date="2026-12-11", basis="local", **kw):
    out = {"date": date, "basis": basis, "tmax_c": "9.8", "tmax_f": "49.6", "tmax_sampled_c": "9.5", "tmin_c": "2.1",
           "tmin_f": "35.8", "tmin_sampled_c": "2.4", "step_h": 3, "samples": 8, "day_complete": True}
    out.update(kw)
    return out


def fc(**kw):
    out = {"station": "KLAX", "model": "gfs", "source": "aws", "run_time": "2026-12-11T06:00:00+00:00",
           "receipt_time": "2026-12-11T09:31:12.481+00:00", "run_age_s": 120, "revision": 0, "supersedes": None,
           "change": "new_run", "horizon_h": 168,
           "grid": {"lat": "33.94", "lon": "-118.41", "km": "4.2", "interp": "bilinear", "station_elev_m": 38,
                    "model_elev_m": None},
           "days": [day(), day(basis="lst")], "hourly": None, "attribution": "Source: model data, see the docs."}
    out.update(kw)
    return out


def arrived(record, **kw):
    out = {"type": "new_forecast_arrived", "schema_version": 1, "cached": False, "snapshot": False, "seq": 7,
           "data": [record], "channel": "mobs.fcst." + record["station"].lower()}
    out.update(kw)
    return out


class Ws:
    def __init__(self):
        self.sent = []

    async def send(self, text):
        self.sent.append(json.loads(text))


def client(**kw):
    return MetarClient(["KNYC"], token="t", url=URL, **kw)


# ---- types ----------------------------------------------------------------------------------------------


def test_record_round_trips_in_the_servers_shape_and_is_hashable():
    row = fc()
    record = ForecastRecord.from_dict(row)
    assert record.to_dict() == row and list(record.to_dict()) == list(row)
    assert record.key == ("KLAX", "gfs", "2026-12-11T06:00:00+00:00", 0)
    assert isinstance(record.days[0], ForecastDay) and record.hourly is None
    assert len({record, ForecastRecord.from_dict(fc())}) == 1
    assert record.day("2026-12-11").tmax_c == "9.8" and record.day("2026-12-11", "lst").basis == "lst"
    assert record.day("2026-12-12") is None


def test_hourly_and_odd_input_do_not_raise():
    hours = [{"time": "2026-12-11T07:00:00+00:00", "temp_c": "5.0", "temp_f": "41.0", "dewpoint_c": None, "dewpoint_f": None}]
    record = ForecastRecord.from_dict(fc(hourly=hours))
    assert record.to_dict()["hourly"] == hours
    bare = ForecastRecord.from_dict({"station": "klax", "days": "x", "grid": 3, "revision": True})
    assert bare.station == "KLAX" and bare.days == () and bare.revision is None and bare.grid.lat is None


# ---- merge ----------------------------------------------------------------------------------------------


def test_merge_keeps_the_newest_run_and_ignores_repeats():
    latest = {}
    assert merge_forecast(latest, fc()) is True
    assert merge_forecast(latest, fc(receipt_time="later", run_age_s=999)) is False  # the same run again
    assert merge_forecast(latest, fc(run_time="2026-12-11T00:00:00+00:00")) is False  # an older run
    assert merge_forecast(latest, fc(revision=1)) is True  # same run, higher revision
    assert merge_forecast(latest, fc(run_time="2026-12-11T12:00:00+00:00", revision=0)) is True
    assert merge_forecast(latest, fc(model="ecmwf")) is True  # models are kept apart
    assert sorted(latest) == [("KLAX", "ecmwf"), ("KLAX", "gfs")]
    assert latest[("KLAX", "gfs")]["run_time"] == "2026-12-11T12:00:00+00:00"
    assert merge_forecast(latest, {"station": "KLAX", "model": "gfs"}) is False
    assert merge_forecast(latest, {"model": "gfs", "run_time": "x"}) is False


def test_the_same_run_replaces_a_daily_copy_when_hourly_arrives():
    latest = {}
    merge_forecast(latest, fc())
    hours = [{"time": "t", "temp_c": "1.0", "temp_f": "33.8", "dewpoint_c": None, "dewpoint_f": None}]
    assert merge_forecast(latest, fc(hourly=hours)) is True
    assert merge_forecast(latest, fc()) is False  # a daily copy never drops the hourly one
    assert latest[("KLAX", "gfs")]["hourly"] == hours


# ---- names and URLs -------------------------------------------------------------------------------------


def test_forecast_channel_names():
    assert forecast_channel("KLAX") == "mobs.fcst.klax"
    assert forecast_channel("mobs.fcst.Kalshi") == "mobs.fcst.kalshi"
    assert forecast_channel("polymarket-us") == "mobs.fcst.polymarket-us"
    for bad in ("", "mobs.metar.klax", "a b", "../x", "k" * 40):
        with pytest.raises(ValueError):
            forecast_channel(bad)
    with pytest.raises(ValueError):
        mobs_ws.channel_name("fcst", "KLAX")  # forecasts have forecast_channel, not a METAR product


def test_forecast_url_and_validation():
    url = forecast_url("wss://mobs.ws/v1/ws/metar", ["klax", "kjfk"], models=["gfs", "ICON"], detail="hourly")
    assert url == "https://mobs.ws/v1/forecast/latest?airports=KLAX%2CKJFK&models=gfs%2Cicon&detail=hourly"
    assert forecast_url("https://mobs.ws", platform="polymarket-us") == "https://mobs.ws/v1/forecast/latest?platform=polymarket-us"
    with pytest.raises(ValueError):
        forecast_url("https://mobs.ws")
    with pytest.raises(ValueError):
        forecast_url("https://mobs.ws", ["KLAX"], platform="kalshi")
    with pytest.raises(ValueError):
        forecast_url("https://mobs.ws", [f"K{i:03d}" for i in range(101)])
    with pytest.raises(ValueError):
        forecast_url("https://mobs.ws", ["KLAX"], detail="minutely")
    with pytest.raises(ValueError):
        forecast_url("https://mobs.ws", ["KLAX"], models=["../x"])
    assert "models=newmodel" in forecast_url("https://mobs.ws", ["KLAX"], models=["newmodel"])  # no list baked into the SDK


# ---- REST -----------------------------------------------------------------------------------------------


def test_rest_helpers(monkeypatch):
    seen = []
    answers = {}

    def fake(target, token, **kw):
        assert kw == {"unredirected": True}  # the forecast helpers keep the key out of redirects
        seen.append((target, token))
        return answers["status"], answers["body"]

    monkeypatch.setattr("mobs_ws.client._get_json", fake)
    answers.update(status=200, body={"data": [fc(), fc(model="icon")], "channel": "mobs.fcst"})
    records = forecast("https://mobs.ws", "tok", ["KLAX"], models=["gfs", "icon"])
    assert [r.model for r in records] == ["gfs", "icon"] and all(isinstance(r, ForecastRecord) for r in records)
    assert seen[-1] == ("https://mobs.ws/v1/forecast/latest?airports=KLAX&models=gfs%2Cicon", "tok")
    answers.update(status=200, body={"station": "KLAX", "model": "gfs", "runs": []})
    assert forecast_history("https://mobs.ws", "tok", "klax", model="GFS", limit=5)["runs"] == []
    assert seen[-1][0] == "https://mobs.ws/v1/forecast/KLAX/runs?model=gfs&limit=5"
    answers.update(status=200, body={"models": {"gfs": {"state": "ok"}}})
    assert forecast_runs("https://mobs.ws")["models"]["gfs"]["state"] == "ok"
    assert seen[-1] == ("https://mobs.ws/v1/forecast/runs", None)
    for bad in (0, 121, True, "5"):
        with pytest.raises(ValueError):
            forecast_history("https://mobs.ws", "tok", "KLAX", limit=bad)
    # bodies as the server sends them: 503 is unavailable with reason forecasts_not_live; forecasts off is a plain-text 404
    for status, code, body in ((403, "not_in_plan", {"error": "not_in_plan", "message": "m"}),
                               (422, "response_too_large", {"error": "response_too_large", "message": "m"}),
                               (503, "unavailable", {"error": "unavailable", "reason": "forecasts_not_live",
                                                     "message": "m", "retry_after_s": 300}),
                               (404, None, {})):
        answers.update(status=status, body=body)
        for call in (lambda: forecast("https://mobs.ws", "tok", ["KLAX"]),
                     lambda: forecast_history("https://mobs.ws", "tok", "KLAX"),
                     lambda: forecast_runs("https://mobs.ws", "tok")):
            with pytest.raises(MobsHTTPError) as err:
                call()
            assert err.value.status == status and err.value.code == code


# ---- subscribe frames -----------------------------------------------------------------------------------


def run(coro):
    return asyncio.run(coro)


def test_subscribe_forecasts_is_its_own_frame():
    async def go():
        c = client()
        c._ws = Ws()
        await c.subscribe(forecasts=["KLAX", "polymarket"], fcst_models=["gfs", "ecmwf"], fcst_detail="hourly")
        return c

    c = run(go())
    assert c._ws.sent == [{"action": "subscribe", "channels": ["mobs.fcst.klax", "mobs.fcst.polymarket"],
                           "fcst_models": ["gfs", "ecmwf"], "fcst_detail": "hourly"}]
    assert c.forecasts == ["mobs.fcst.klax", "mobs.fcst.polymarket"] and c.channels == []


def test_a_call_with_airports_and_forecasts_sends_two_frames_and_the_metar_frame_has_no_forecast_keys():
    async def go():
        c = client()
        c._ws = Ws()
        await c.subscribe(["KJFK"], delta=True, forecasts=["KJFK"], fcst_models=["icon"])
        return c._ws.sent

    metar, fcst = run(go())
    assert metar["icaos"] == ["KJFK"] and metar["delta"] is True
    assert not any(k.startswith("fcst") or k in ("forecasts", "channels") for k in metar)
    assert fcst == {"action": "subscribe", "channels": ["mobs.fcst.kjfk"], "fcst_models": ["icon"]}


def test_a_plain_subscribe_is_unchanged_and_bad_forecast_arguments_send_nothing():
    async def go():
        c = client()
        c._ws = Ws()
        await c.subscribe()
        await c.subscribe(["KJFK"])
        for kw in ({"forecasts": ["no way"]}, {"fcst_models": ["../"]}, {"fcst_detail": "minutely"}, {"fcst_models": []}):
            with pytest.raises(ValueError):
                await c.subscribe(["KSEA"], **kw)
        return c._ws.sent

    assert run(go()) == [{"action": "subscribe", "icaos": []}, {"action": "subscribe", "icaos": ["KJFK"]}]


def test_models_only_and_unsubscribe():
    async def go():
        c = client()
        c._ws = Ws()
        await c.subscribe(fcst_models=["gfs"])
        await c.subscribe_forecasts(["KLAX", "KSEA"])
        merge_forecast(c.forecast_latest, fc())
        merge_forecast(c.forecast_latest, fc(station="KSEA"))
        await c.unsubscribe_forecasts(["klax"])
        return c

    c = run(go())
    assert c._ws.sent == [{"action": "subscribe", "fcst_models": ["gfs"]},
                          {"action": "subscribe", "channels": ["mobs.fcst.klax", "mobs.fcst.ksea"]},
                          {"action": "unsubscribe", "channels": ["mobs.fcst.klax"]}]
    assert c.forecasts == ["mobs.fcst.ksea"] and list(c.forecast_latest) == [("KSEA", "gfs")]


def test_forecast_channels_given_to_subscribe_channels_never_share_a_frame_with_metar_channels():
    async def go():
        c = client()
        c._ws = Ws()
        await c.subscribe_channels(["mobs.metar.kjfk", "mobs.fcst.kjfk", "mobs.hf.kjfk"])
        await c.unsubscribe_channels(["mobs.fcst.kjfk", "mobs.metar.kjfk"])
        await c.subscribe_channels([])  # as before 0.21.0: an (empty) channels frame is still sent
        await c.subscribe_channels(["mobs.fcst.ksea"])  # only forecast names: no METAR frame
        return c

    c = run(go())
    assert c._ws.sent == [{"action": "subscribe", "channels": ["mobs.metar.kjfk", "mobs.hf.kjfk"]},
                          {"action": "subscribe", "channels": ["mobs.fcst.kjfk"]},  # the METAR frame goes first
                          {"action": "unsubscribe", "channels": ["mobs.metar.kjfk"]},
                          {"action": "unsubscribe", "channels": ["mobs.fcst.kjfk"]},
                          {"action": "subscribe", "channels": []},
                          {"action": "subscribe", "channels": ["mobs.fcst.ksea"]}]
    assert c.channels == ["mobs.hf.kjfk"] and c.forecasts == ["mobs.fcst.ksea"]


def test_subscribe_and_unsubscribe_take_forecast_names_out_of_a_channels_argument():
    async def go():
        c = client()
        c._ws = Ws()
        await c.subscribe(["KJFK"], channels=["mobs.fcst.kjfk", "mobs.metar.kjfk"])
        await c.subscribe(channels=["mobs.fcst.klax"])  # forecast names only: no METAR frame at all
        await c.unsubscribe(channels=["mobs.fcst.klax", "mobs.metar.kjfk"], icaos=None)
        await c.unsubscribe(forecasts=["KJFK"])
        return c

    c = run(go())
    assert c._ws.sent == [
        {"action": "subscribe", "icaos": ["KJFK"], "channels": ["mobs.metar.kjfk"]},
        {"action": "subscribe", "channels": ["mobs.fcst.kjfk"]},
        {"action": "subscribe", "channels": ["mobs.fcst.klax"]},
        {"action": "unsubscribe", "channels": ["mobs.metar.kjfk"]},
        {"action": "unsubscribe", "channels": ["mobs.fcst.klax"]},
        {"action": "unsubscribe", "channels": ["mobs.fcst.kjfk"]},
    ]
    for frame in c._ws.sent:
        names = frame.get("channels", [])
        assert all(n.startswith("mobs.fcst.") for n in names) or not any(n.startswith("mobs.fcst.") for n in names)


def test_a_single_string_is_one_station_and_a_generator_is_read_once():
    async def go():
        c = client()
        c._ws = Ws()
        await c.subscribe(forecasts="KLAX", fcst_models=(m for m in ["gfs"]))
        await c.subscribe_forecasts((s for s in ["KSEA"]))
        return c

    c = run(go())
    assert c._ws.sent == [{"action": "subscribe", "channels": ["mobs.fcst.klax"], "fcst_models": ["gfs"]},
                          {"action": "subscribe", "channels": ["mobs.fcst.ksea"]}]


def test_on_reconnect_forecasts_come_after_the_metar_resume_in_their_own_frames_in_chunks():
    async def go():
        c = client(forecasts=[f"K{i:03d}" for i in range(120)], fcst_models=["gfs", "icon"], fcst_detail="daily")
        c.platforms = ["kalshi"]
        c.seq, c.boot_id = 9, "boot"
        c._ws = Ws()
        c.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"]})
        assert c._forecast_pending is True and c._grant_resume_pending is True
        await c._flush_grant_resume()
        return c

    c = run(go())
    kinds = ["fcst" if any(k.startswith("fcst") or "mobs.fcst." in json.dumps(f) for k in f) else "metar" for f in c._ws.sent]
    assert kinds == ["metar", "fcst", "fcst", "fcst", "fcst"], kinds
    options, *stations = c._ws.sent[1:]
    assert options == {"action": "subscribe", "fcst_models": ["gfs", "icon"], "fcst_detail": "daily"}
    assert [len(f["channels"]) for f in stations] == [50, 50, 20] and all(set(f) == {"action", "channels"} for f in stations)
    assert c._ws.sent[0].get("platform") == "kalshi"


def test_a_client_with_options_but_no_stations_sends_no_forecast_frame_on_connect():
    c = client(fcst_detail="hourly")
    assert c.forecast_reconnect_bodies() == []
    c.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"]})
    assert c._forecast_pending is False


def test_a_name_with_no_forecast_is_dropped_and_listed():
    c = client(forecasts=["KLAX", "KBAD", "KSEA"])
    refusal = {"type": "error", "code": "invalid_airports", "message": "m", "icaos": ["KBAD"], "channels": ["mobs.fcst.kbad"]}
    c.handle_frame(refusal)
    assert c.last_forecast_error == refusal and c.forecasts == ["mobs.fcst.klax", "mobs.fcst.ksea"]
    assert c.forecast_dropped == ["mobs.fcst.kbad"]
    assert c.forecast_reconnect_bodies() == [{"action": "subscribe", "channels": ["mobs.fcst.klax", "mobs.fcst.ksea"]}]


def test_a_plan_or_allowance_refusal_keeps_the_names_and_sends_them_last():
    c = client(forecasts=["KLAX", "polymarket", "KSEA"])
    refusal = {"type": "error", "code": "airport_limit", "message": "m", "icaos": ["KAUS"], "channels": ["mobs.fcst.polymarket"]}
    c.handle_frame(refusal)
    assert c.forecasts == ["mobs.fcst.klax", "mobs.fcst.polymarket", "mobs.fcst.ksea"]  # kept: it can pass later
    assert c.forecast_reconnect_bodies() == [{"action": "subscribe", "channels": ["mobs.fcst.klax", "mobs.fcst.ksea"]},
                                             {"action": "subscribe", "channels": ["mobs.fcst.polymarket"]}]
    # a name this socket already holds is never parked (a repeat of it in a refused frame changed nothing)
    c2 = client(forecasts=["KLAX"])
    c2.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"], "fcst_icaos": ["KLAX"]})
    c2.handle_frame({"type": "error", "code": "not_in_plan", "message": "m", "channels": ["mobs.fcst.klax"]})
    assert c2._forecast_refused == set()
    # the error stays until the next forecast error or forecast data, not until any subscription_updated
    c.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"], "fcst_icaos": ["KLAX"]})
    assert c.last_forecast_error == refusal
    c.handle_frame({"type": "new_forecast_arrived", "data": [fc()]})
    assert c.last_forecast_error is None
    soft = {"type": "error", "code": "unavailable", "reason": "forecasts_not_live", "message": "m", "channels": ["mobs.fcst.klax"]}
    c.handle_frame(soft)
    assert c.last_forecast_error == soft and c.forecasts == ["mobs.fcst.klax", "mobs.fcst.polymarket", "mobs.fcst.ksea"]


def test_options_set_at_construction_go_in_their_own_frame_before_the_first_stations_of_a_socket():
    async def go():
        c = client(fcst_models=["gfs"], fcst_detail="hourly")
        c._ws = Ws()
        await c.subscribe_forecasts(["KLAX"])
        await c.subscribe_forecasts(["KSEA"])
        c._fcst_opts_sent = False  # a new socket
        await c.subscribe_forecasts(["KDEN"], models=["icon"])
        return c._ws.sent

    sent = run(go())
    assert sent[0] == {"action": "subscribe", "fcst_models": ["gfs"], "fcst_detail": "hourly"}
    assert sent[1] == {"action": "subscribe", "channels": ["mobs.fcst.klax"]}
    assert sent[2] == {"action": "subscribe", "channels": ["mobs.fcst.ksea"]}
    # an explicit options call is one frame, and carries both stored keys
    assert sent[3] == {"action": "subscribe", "channels": ["mobs.fcst.kden"], "fcst_models": ["icon"], "fcst_detail": "hourly"}
    assert len(sent) == 4


def test_a_refused_first_station_cannot_cost_the_options_and_an_options_only_call_carries_both_keys():
    async def go():
        c = client(fcst_models=["gfs"], fcst_detail="hourly")
        c._ws = Ws()
        await c.subscribe_forecasts(["KBAD"])  # refused later by the server; the options already went in their own frame
        await c.subscribe_forecasts(["KLAX"])
        d = client(fcst_detail="hourly")
        d._ws = Ws()
        await d.subscribe_forecasts(models=["gfs"])
        return c._ws.sent, d._ws.sent

    sent, only = run(go())
    assert sent[0] == {"action": "subscribe", "fcst_models": ["gfs"], "fcst_detail": "hourly"}
    assert sent[2] == {"action": "subscribe", "channels": ["mobs.fcst.klax"]}
    assert only == [{"action": "subscribe", "fcst_models": ["gfs"], "fcst_detail": "hourly"}]


def test_the_names_that_were_fine_in_a_partly_refused_frame_are_sent_again_at_once():
    async def go():
        c = client(forecasts=["KLAX", "KBAD", "KSEA"])
        c._ws = Ws()
        c.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"], "fcst_icaos": []})
        await c._flush_grant_resume()
        c._ws.sent.clear()
        refusal = {"type": "error", "code": "invalid_airports", "message": "m", "icaos": ["KBAD"], "channels": ["mobs.fcst.kbad"]}
        c.handle_frame(refusal)
        await c._flush_grant_resume()
        first = list(c._ws.sent)
        c.handle_frame(refusal)  # the same refusal again names nothing new: no second resend (no loop)
        await c._flush_grant_resume()
        return c, first

    c, first = run(go())
    assert first == [{"action": "subscribe", "channels": ["mobs.fcst.klax", "mobs.fcst.ksea"]}]
    assert len(c._ws.sent) == 1 and c.forecast_dropped == ["mobs.fcst.kbad"]


def test_a_plan_refusal_parks_the_names_and_resends_only_the_rest():
    async def go():
        c = client(forecasts=["KLAX", "KDEN", "KSEA"])
        c._ws = Ws()
        c.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"], "fcst_icaos": []})
        await c._flush_grant_resume()
        c._ws.sent.clear()
        c.handle_frame({"type": "error", "code": "not_in_plan", "message": "m", "channels": ["mobs.fcst.kden"],
                        "platforms": ["kalshi"], "plan": "sandbox"})
        await c._flush_grant_resume()
        return c

    c = run(go())
    assert c._ws.sent == [{"action": "subscribe", "channels": ["mobs.fcst.klax", "mobs.fcst.ksea"]}]
    assert c.forecasts == ["mobs.fcst.klax", "mobs.fcst.kden", "mobs.fcst.ksea"]  # kept, and sent last on a reconnect


def test_the_resend_of_a_partly_refused_frame_carries_the_options_again():
    async def go():
        c = client(fcst_detail="hourly")
        c._ws = Ws()
        c.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"], "fcst_icaos": []})
        await c._flush_grant_resume()
        await c.subscribe_forecasts(["KLAX", "KBAD"], models=["gfs"])  # one frame with both options
        c._ws.sent.clear()
        c.handle_frame({"type": "error", "code": "invalid_airports", "message": "m", "icaos": ["KBAD"], "channels": ["mobs.fcst.kbad"]})
        await c._flush_grant_resume()
        return c._ws.sent

    assert run(go()) == [{"action": "subscribe", "fcst_models": ["gfs"], "fcst_detail": "hourly"},
                         {"action": "subscribe", "channels": ["mobs.fcst.klax"]}]


def test_forecast_names_are_checked_before_the_metar_frame_goes_out():
    async def go():
        c = client()
        c._ws = Ws()
        for call in (c.subscribe_channels, c.unsubscribe_channels):
            with pytest.raises(ValueError):
                await call(["mobs.metar.kjfk", "mobs.fcst.bad!"])
        return c

    c = run(go())
    assert c._ws.sent == [] and c.channels == []


def test_the_constructor_normalises_forecasts_like_subscribe():
    c = client(forecasts="KLAX")
    assert c.forecasts == ["mobs.fcst.klax"]
    assert client(forecasts=["klax", "KLAX", "kalshi"]).forecasts == ["mobs.fcst.klax", "mobs.fcst.kalshi"]


def test_a_repeated_run_ready_in_another_zone_spelling_is_still_once_and_updates_the_count():
    runs = []
    c = client(on_forecast_run=runs.append)
    c.handle_frame({"type": "forecast_run_ready", "model": "gfs", "run_time": "2026-12-11T06:00:00Z", "stations": 3})
    c.handle_frame({"type": "forecast_run_ready", "model": "gfs", "run_time": "2026-12-11T06:00:00+00:00", "stations": 5})
    assert len(runs) == 1 and c.forecast_runs["gfs"]["stations"] == 5


def test_the_older_rest_helpers_keep_their_header_and_only_the_forecast_ones_use_the_unredirected_one(monkeypatch):
    from mobs_ws import client as mod

    seen = []

    class Resp:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return b'{"data": []}'

    monkeypatch.setattr(mod.urllib.request, "urlopen", lambda request, timeout: seen.append(request) or Resp())
    mod.fetch_latest("https://mobs.ws", "tok", ["KJFK"])
    mod.fetch_datis_latest("https://mobs.ws", "tok", ["KJFK"])
    assert [r.headers.get("Authorization") for r in seen] == ["Bearer tok", "Bearer tok"]
    assert all(not r.unredirected_hdrs for r in seen)


def test_a_mixed_channel_list_is_not_a_forecast_refusal():
    c = client(datis=["KJFK"])
    c.datis_supported = True
    mixed = {"type": "error", "code": "not_in_plan", "message": "m", "channels": ["mobs.metar.kjfk", "mobs.fcst.kjfk"]}
    c.handle_frame(mixed)
    assert c.last_forecast_error is None and c.last_error == mixed


def test_a_frame_whose_data_is_one_object_is_still_read():
    got = []
    c = client(on_forecast=got.append)
    c.handle_frame({"type": "new_forecast_arrived", "data": fc()})
    assert len(got) == 1 and got[0]["station"] == "KLAX"


def test_merge_edge_cases_the_review_found():
    latest = {}
    assert merge_forecast(latest, fc(revision=None)) is True
    assert merge_forecast(latest, fc(revision=0)) is True  # a missing revision is the lowest
    assert merge_forecast(latest, fc(run_time="2026-12-11T06:00:00Z", revision=0)) is False  # Z is the same instant
    assert merge_forecast(latest, fc(run_time="2026-12-11T05:00:00Z")) is False
    assert merge_forecast(latest, fc(run_time="2026-12-11T12:00:00Z")) is True


def test_the_handshake_and_the_metar_reconnect_frames_never_carry_forecasts():
    c = client(forecasts=["KLAX"], fcst_models=["gfs"], fcst_detail="hourly")
    c.channels = ["mobs.metar.kjfk"]
    assert "fcst" not in c.handshake_url() and "KLAX" not in c.handshake_url()
    bodies = c.reconnect_subscribe_bodies()
    assert not any(k.startswith("fcst") or "mobs.fcst.klax" in json.dumps(b) for b in bodies for k in b)
    only = client(forecasts=["KLAX"])
    assert only.has_grants() is False  # forecasts are not grants: a forecast-only client sends no METAR resume


# ---- frames ---------------------------------------------------------------------------------------------


def test_forecast_frames_do_not_touch_seq_latest_or_on_record():
    got, runs, records = [], [], []
    c = client(on_forecast=got.append, on_forecast_run=runs.append, on_record=records.append)
    c.seq = 5
    c.handle_frame(arrived(fc(), seq=900))
    c.handle_frame(arrived(fc(), seq=901, cached=True, snapshot=True))  # a snapshot copy of the same run
    c.handle_frame(arrived(fc(revision=1)))
    c.handle_frame({"type": "forecast_run_ready", "schema_version": 1, "model": "gfs",
                    "run_time": "2026-12-11T06:00:00+00:00", "stations": 1500, "seq": 902})
    c.handle_frame({"type": "forecast_run_ready", "model": "gfs", "run_time": "2026-12-10T18:00:00+00:00", "stations": 3})
    assert c.seq == 5 and c.latest == {} and records == [] and c.older == {}
    assert [r["revision"] for r in got] == [0, 1] and len(runs) == 1
    assert c.forecast_runs["gfs"]["stations"] == 1500
    assert ForecastRecord.from_dict(c.forecast_latest[("KLAX", "gfs")]).revision == 1


def test_held_forecast_mirrors_and_a_resend_flag_only_on_the_first_update_of_a_socket():
    c = client(forecasts=["KLAX"])
    c.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"], "fcst_icaos": ["klax"],
                    "fcst_models": ["gfs", "icon"], "fcst_detail": "daily"})
    assert c.held_forecast == ["KLAX"] and c.held_fcst_models == ["gfs", "icon"] and c.held_fcst_detail == "daily"
    assert c._forecast_pending is True
    c._forecast_pending = False
    c.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"]})
    assert c.held_forecast == [] and c.held_fcst_detail is None and c._forecast_pending is False


def test_forecast_refusals_are_kept_and_do_not_disturb_datis():
    c = client(datis=["KJFK"])
    c.datis_supported = True
    soft = {"type": "error", "code": "unavailable", "reason": "forecasts_not_live", "message": "Forecasts are not live.",
            "channels": ["mobs.fcst.klax"]}
    c.handle_frame(soft)
    assert c.last_forecast_error == soft and c.last_error == soft and c.datis_supported is True
    plan = {"type": "error", "code": "not_in_plan", "message": "m", "channels": ["mobs.fcst.klax"]}
    c.handle_frame(plan)
    assert c.last_forecast_error == plan
    c.last_forecast_error = None
    c.handle_frame({"type": "error", "code": "forbidden", "message": "m"})
    assert c.last_forecast_error is None


def test_unknown_frames_are_still_ignored_and_reach_on_frame():
    frames = []
    c = client(on_frame=frames.append)
    c.seq = 3
    for kind in ("new_forecast_blob_arrived", "forecast_run_cancelled", "something_new"):
        c.handle_frame({"type": kind, "seq": 99, "data": [{"x": 1}], "model": "gfs"})
    c.handle_frame({"type": "new_forecast_arrived", "data": "not a list"})
    c.handle_frame({"type": "new_forecast_arrived", "data": [None, 3, {"station": "KLAX"}]})
    c.handle_frame({"type": "forecast_run_ready", "model": 4})
    assert c.seq == 3 and c.forecast_latest == {} and c.latest == {} and len(frames) == 6


# ---- a real socket: own frame, reconnect, unknown frames ------------------------------------------------


def test_over_a_socket_forecasts_resubscribe_after_a_reconnect_in_their_own_frames():
    received: list[list[dict]] = []
    sessions: list[int] = []

    async def server_handler(ws):
        mine: list[dict] = []
        received.append(mine)
        sessions.append(1)
        await ws.send(json.dumps({"type": "subscription_updated", "icaos": ["KNYC"], "fcst_icaos": []}))
        await ws.send(json.dumps({"type": "a_frame_from_the_future", "seq": 50}))
        try:
            async for text in ws:
                body = json.loads(text)
                mine.append(body)
                if "mobs.fcst.kbad" in body.get("channels", []):  # refused as a whole, like the server does
                    await ws.send(json.dumps({"type": "error", "code": "invalid_airports", "message": "no forecast",
                                              "icaos": ["KBAD"], "channels": ["mobs.fcst.kbad"]}))
                    await asyncio.sleep(0.2)  # let the client read the refusal before the socket goes
                    await ws.close()
                elif "channels" in body:
                    await ws.send(json.dumps(arrived(fc(revision=len(sessions) - 1))))
                    await ws.send(json.dumps({"type": "forecast_run_ready", "model": "gfs",
                                              "run_time": "2026-12-11T06:00:00+00:00", "stations": 1, "seq": 9}))
                    if len(sessions) == 1:
                        await ws.close()
        except Exception:
            pass

    async def go():
        async with serve(server_handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            c = MetarClient(["KNYC"], token="t", url=f"ws://127.0.0.1:{port}/v1/ws/metar", snapshot=False, resume=False,
                            forecasts=["KLAX", "KBAD"], fcst_models=["gfs"], fcst_detail="daily")
            c.on_forecast_run = lambda m: c.stop() if len(sessions) == 2 else None
            await asyncio.wait_for(c.run_forever(), timeout=20)
            return c

    c = asyncio.run(go())
    assert len(sessions) == 2
    options = {"action": "subscribe", "fcst_models": ["gfs"], "fcst_detail": "daily"}
    first, second = received
    # Session 1: the options, then the stations in one frame; KBAD is refused as a whole and dropped.
    assert first[0] == options and first[1] == {"action": "subscribe", "channels": ["mobs.fcst.klax", "mobs.fcst.kbad"]}
    # Session 2 (after the refusal): KBAD is not sent again, and KLAX still is.
    assert second[0] == options and second[1] == {"action": "subscribe", "channels": ["mobs.fcst.klax"]}
    assert c.forecasts == ["mobs.fcst.klax"] and c.forecast_dropped == ["mobs.fcst.kbad"]
    assert c.forecast_latest[("KLAX", "gfs")]["revision"] == 1 and c.seq is None
    for frames in received:
        assert all("icaos" not in f and "since_seq" not in f for f in frames)


def test_over_a_socket_a_platform_grant_is_resumed_before_the_forecast_frames():
    received: list[dict] = []

    async def server_handler(ws):
        await ws.send(json.dumps({"type": "subscription_updated", "icaos": ["KNYC"]}))
        try:
            async for text in ws:
                received.append(json.loads(text))
                if len(received) >= 3:
                    await ws.close()
        except Exception:
            pass

    async def go():
        async with serve(server_handler, "127.0.0.1", 0) as server:
            port = server.sockets[0].getsockname()[1]
            c = MetarClient(["KNYC"], token="t", url=f"ws://127.0.0.1:{port}/v1/ws/metar", snapshot=False, resume=False,
                            forecasts=["KLAX"], fcst_models=["gfs"])
            c.platforms = ["polymarket"]
            c._session_open = False
            task = asyncio.create_task(c.run_forever())
            for _ in range(200):
                if len(received) >= 3:
                    break
                await asyncio.sleep(0.05)
            c.stop()
            await asyncio.wait_for(task, timeout=10)

    asyncio.run(go())
    assert received[0].get("platform") == "polymarket" and not any(k.startswith("fcst") for k in received[0])
    assert received[1] == {"action": "subscribe", "fcst_models": ["gfs"]}
    assert received[2] == {"action": "subscribe", "channels": ["mobs.fcst.klax"]}


def test_url_checks_from_the_review():
    assert forecast_url("https://mobs.ws", ["klax", "KLAX", " kjfk "]).endswith("airports=KLAX%2CKJFK")
    assert forecast_url("https://mobs.ws", "klax").endswith("airports=KLAX")  # one string is one station
    for bad in (["KLAX,KJFK"], [""], ["KLA"], ["K LAX"]):
        with pytest.raises(ValueError):
            forecast_url("https://mobs.ws", bad)
    assert forecast_url("https://mobs.ws", platform="polymarket_com").endswith("platform=polymarket")  # the SDK's own slug
    assert forecast_url("https://mobs.ws", platform="polymarket_us").endswith("platform=polymarket-us")
    assert "models=new-model" in forecast_url("https://mobs.ws", ["KLAX"], models=["new-model"])


def test_the_token_goes_in_an_unredirected_header_and_never_in_the_url(monkeypatch):
    from mobs_ws import client as mod

    seen = []

    class Resp:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return b'{"data": []}'

    monkeypatch.setattr(mod.urllib.request, "urlopen", lambda request, timeout: seen.append(request) or Resp())
    assert forecast("https://mobs.ws", "secret-token", ["KLAX"]) == []
    request = seen[0]
    assert "Authorization" not in request.headers  # the normal headers are the ones a redirect copies
    assert request.unredirected_hdrs["Authorization"] == "Bearer secret-token"
    assert "secret-token" not in request.full_url


def test_a_bool_is_not_a_step_count_and_a_repeated_run_ready_is_quiet():
    assert ForecastDay.from_dict({"date": "d", "basis": "local", "step_h": True, "samples": False}).step_h is None
    runs = []
    c = client(on_forecast_run=runs.append)
    ready = {"type": "forecast_run_ready", "model": "gfs", "run_time": "2026-12-11T06:00:00+00:00", "stations": 5}
    c.handle_frame(ready)
    c.handle_frame(dict(ready))  # the server may repeat a run_time
    assert len(runs) == 1


# ---- package hygiene ------------------------------------------------------------------------------------


def test_exports():
    for name in ("ForecastRecord", "ForecastDay", "forecast", "forecast_channel", "merge_forecast", "forecast_history"):
        assert name in mobs_ws.__all__ and hasattr(mobs_ws, name)
    assert "fcst" not in mobs_ws.CHANNEL_PRODUCTS  # station_url keeps its four METAR products


def test_no_banned_words_or_agency_names_in_the_forecast_surface():
    banned = ["de" + "layed", "coming " + "soon", "metar" + r"\." + "ws", "metar" + "ws", r"\$\s?\d"]
    pattern = re.compile("|".join(banned), re.I)
    agencies = re.compile(r"\b(?:N" + "WS|NO" + "AA|NC" + "EP|DW" + "D|ECM" + "WF|Deu" + "tscher)\\b")  # case-sensitive
    for path in [ROOT / "src" / "mobs_ws" / "client.py", Path(__file__), ROOT / "README.md", ROOT.parent / "CHANGELOG.md"]:
        text = path.read_text(encoding="utf-8").replace("https://mobs.ws", "").replace("mobs.ws", "")
        assert not pattern.findall(text), path.name
        assert not agencies.findall(text), (path.name, agencies.findall(text))
