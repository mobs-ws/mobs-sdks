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
    out = {"station": "KLAX", "model": "gfs", "source": "noaa-gfs", "run_time": "2026-12-11T06:00:00+00:00",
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
    url = forecast_url("wss://mobs.ws/v1/ws/metar", ["klax", "kjfk"], models=["gfs", "ECMWF"], detail="hourly")
    assert url == "https://mobs.ws/v1/forecast/latest?airports=KLAX%2CKJFK&models=gfs%2Cecmwf&detail=hourly"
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

    def fake(target, token):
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
    for status, code in ((403, "not_in_plan"), (422, "response_too_large"), (503, "forecasts_not_live"), (404, "not_found")):
        answers.update(status=status, body={"error": code, "message": "m"})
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
        return c

    c = run(go())
    assert c._ws.sent == [{"action": "subscribe", "channels": ["mobs.fcst.kjfk"]},
                          {"action": "subscribe", "channels": ["mobs.metar.kjfk", "mobs.hf.kjfk"]},
                          {"action": "unsubscribe", "channels": ["mobs.fcst.kjfk"]},
                          {"action": "unsubscribe", "channels": ["mobs.metar.kjfk"]}]
    assert c.channels == ["mobs.hf.kjfk"] and c.forecasts == []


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


def test_over_a_socket_forecasts_resubscribe_after_a_reconnect_in_their_own_frame():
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
                if "channels" in body:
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
                            forecasts=["KLAX"], fcst_models=["gfs"], fcst_detail="daily")
            c.on_forecast_run = lambda m: c.stop() if len(sessions) == 2 else None
            await asyncio.wait_for(c.run_forever(), timeout=20)
            return c

    c = asyncio.run(go())
    assert len(sessions) == 2
    want = {"action": "subscribe", "channels": ["mobs.fcst.klax"], "fcst_models": ["gfs"], "fcst_detail": "daily"}
    for frames in received:
        assert want in frames
        assert not any("fcst_models" in f for f in frames if f is not want and f != want)
    assert c.forecast_latest[("KLAX", "gfs")]["revision"] == 1 and c.seq is None


# ---- package hygiene ------------------------------------------------------------------------------------


def test_exports():
    for name in ("ForecastRecord", "ForecastDay", "forecast", "forecast_channel", "merge_forecast", "forecast_history"):
        assert name in mobs_ws.__all__ and hasattr(mobs_ws, name)
    assert "fcst" not in mobs_ws.CHANNEL_PRODUCTS  # station_url keeps its four METAR products


def test_no_banned_words_in_the_forecast_surface():
    banned = ["de" + "layed", "coming " + "soon", "metar" + r"\." + "ws", "metar" + "ws", r"\$\s?\d"]
    pattern = re.compile("|".join(banned), re.I)
    for path in [ROOT / "src" / "mobs_ws" / "client.py", Path(__file__), ROOT / "README.md", ROOT.parent / "CHANGELOG.md"]:
        text = path.read_text(encoding="utf-8").replace("https://mobs.ws", "").replace("mobs.ws", "")
        assert not pattern.findall(text), path.name
