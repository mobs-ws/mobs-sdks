"""Direct feeds (experimental) and the rest of the live protocol, pinned to the server's public docs
(wire names unchanged: early=experimental, "early", early_metar_arrived, early_versions, supersedes_early). No server needed."""
from __future__ import annotations

import json
from urllib.parse import parse_qs, urlsplit

import mobs_ws
from mobs_ws import MetarClient, apply_awc_confirmed, handshake_url

URL = "wss://mobs.ws/v1/ws/metar"
LABEL = "EXPERIMENTAL EARLY PRINT. NOT THE AWC PRINT."

# The two example frames from the server's WebSocket docs (Direct feeds (experimental)), verbatim.
METAR_FRAME = json.loads(
    '{"type":"early_metar_arrived","seq":4830,"cached":false,"replay":false,"early":{"icao":"CYYZ","raw_metar":"METAR CYYZ 071200Z 03006KT 10SM -RA BKN040 OVC052 07/05 A2979 RMK SC5SC3 SLP093","obs_time":"2026-12-07T12:00:00+00:00","report_type":"METAR","arrived_at":"2026-12-07T12:01:04.120+00:00","source":"msc","early_versions":"early:2026-12-07T12:00:00+00:00/METAR/0","label":"'
    + LABEL
    + '","experimental":true,"official":false,"cor":false,"awc_report_type_confirmed":false,"awc_expected_by":"2026-12-07T12:03:26.120+00:00","print_class":"experimental","settlement_print":false,"platforms_class":{"polymarket":{"settlement_print":false}},"print_values":{"rmk_t":{"temp_c_x10":null,"dewp_c_x10":null},"body":{"temp_c":7,"dewp_c":5}}}}'
)
SPECI_FRAME = json.loads(
    '{"type":"early_metar_arrived","seq":4831,"cached":false,"replay":false,"early":{"icao":"CYYZ","raw_metar":"SPECI CYYZ 071235Z 03012G20KT 8SM -RA BKN035 OVC050 07/05 A2978 RMK SC5SC3 SLP092","obs_time":"2026-12-07T12:35:00+00:00","report_type":"SPECI","arrived_at":"2026-12-07T12:36:04.120+00:00","source":"msc","early_versions":"early:2026-12-07T12:35:00+00:00/SPECI/0","label":"'
    + LABEL
    + '","experimental":true,"official":false,"cor":false,"awc_report_type_confirmed":false,"awc_expected_by":"2026-12-07T12:38:26.120+00:00","print_class":"speci","settlement_print":false,"platforms_class":{"polymarket":{"settlement_print":false,"qualifier":"speci"}},"print_values":{"rmk_t":{"temp_c_x10":null,"dewp_c_x10":null},"body":{"temp_c":7,"dewp_c":5}}}}'
)


def client(**kw):
    return MetarClient(["CYYZ"], token="t", url="ws://127.0.0.1:9/v1/ws/metar", **kw)


def test_wire_names_for_the_opt_in_are_unchanged():
    query = parse_qs(urlsplit(handshake_url(URL, ["CYYZ"], early=True)).query)
    assert query["early"] == ["experimental"]
    assert "early" not in parse_qs(urlsplit(handshake_url(URL, ["CYYZ"])).query)
    both = parse_qs(urlsplit(handshake_url(URL, ["CYYZ"], early=True, fields="trader")).query)
    assert both["early"] == ["experimental"] and both["fields"] == ["trader"]


def test_set_early_sends_early_experimental_and_null_on_the_wire():
    sent = []

    class Ws:
        async def send(self, text):
            sent.append(json.loads(text))

    import asyncio

    async def run():
        c = client()
        c._ws = Ws()
        await c.set_early(True)
        await c.set_early(False)

    asyncio.run(run())
    assert sent == [{"action": "subscribe", "early": "experimental"}, {"action": "subscribe", "early": None}]


def test_the_docs_example_frames_land_in_the_early_book_with_label_and_classification_intact():
    c = client(early=True)
    seen = []
    c.on_early = seen.append
    c.handle_frame({"type": "subscription_updated", "icaos": ["CYYZ"], "protocol": 4, "early": "experimental"})
    c.handle_frame(METAR_FRAME)
    assert c.latest == {} and c.seq == 4830
    held = c.early_latest["CYYZ"]
    assert held["label"] == LABEL and held["official"] is False and held["experimental"] is True
    assert held["settlement_print"] is False and held["print_class"] == "experimental"
    assert mobs_ws.is_settlement_print(held, "polymarket") is False and mobs_ws.qualifier(held, "polymarket") is None
    # A SPECI is labeled like the official stream and arrives for a later obs_time: it replaces the METAR copy.
    c.handle_frame(SPECI_FRAME)
    held = c.early_latest["CYYZ"]
    assert held["report_type"] == "SPECI" and held["print_class"] == "speci" and c.seq == 4831
    assert mobs_ws.qualifier(held, "polymarket") == "speci" and mobs_ws.is_settlement_print(held, "polymarket") is False
    assert len(seen) == 2 and c.latest == {}


def test_a_replayed_early_frame_advances_seq_and_a_cached_one_does_not():
    c = client(early=True)
    replayed = dict(METAR_FRAME, replay=True, seq=10)
    c.handle_frame(replayed)
    assert c.seq == 10 and "CYYZ" in c.early_latest
    cached = json.loads(json.dumps(SPECI_FRAME))
    cached["cached"], cached["seq"] = True, 99
    c.handle_frame(cached)
    assert c.seq == 10


def test_a_refused_opt_in_is_kept_on_last_early_error():
    c = client(early=True)
    c.handle_frame({"type": "subscription_updated", "icaos": ["CYYZ"]})
    refusal = {"type": "error", "code": "not_in_plan", "message": "Direct feeds (experimental) are included in Platform and Pro.",
               "plan": "sandbox", "platforms": ["polymarket"]}
    c.handle_frame(refusal)
    assert c.last_early_error == refusal and c.last_error == refusal and c.early_on is False
    unavailable = {"type": "error", "code": "unavailable", "message": "Direct feeds (experimental) are not available on this server"}
    c.handle_frame(unavailable)
    assert c.last_early_error == unavailable
    # A refusal for something else does not touch it.
    other = {"type": "error", "code": "not_in_plan", "message": "channel not in your plan", "channels": ["mobs.datis.klga"]}
    c.handle_frame(other)
    assert c.last_early_error == unavailable and c.last_error == other


def test_a_server_that_drops_the_opt_in_clears_the_book():
    c = client(early=True)
    c.handle_frame({"type": "subscription_updated", "icaos": ["CYYZ"], "early": "experimental"})
    c.handle_frame(METAR_FRAME)
    c.handle_frame({"type": "error", "code": "unavailable", "message": "Direct feeds (experimental) are not available on this server"})
    c.handle_frame({"type": "subscription_updated", "icaos": ["CYYZ"]})
    assert c.early_on is False and c.early_latest == {}


def test_plan_state_and_lag_are_mirrored_from_subscription_updated():
    c = client()
    assert c.plan_state is None and c.lag is None
    c.handle_frame({
        "type": "subscription_updated", "channels": ["mobs.metar.kalshi"],
        "plan_state": {"tier": "sandbox", "platforms": ["kalshi"], "rt_station": "KDEN", "lag_s": 30},
        "lag": {"mobs.metar.kalshi": {"lag_s": 30, "realtime_stations": ["KDEN"]}},
        "reason": "rt_station_changed",
    })
    assert c.plan_state["tier"] == "sandbox" and c.lag["mobs.metar.kalshi"]["lag_s"] == 30
    c.handle_frame({"type": "subscription_updated", "channels": ["mobs.metar.kalshi"],
                    "plan_state": {"tier": "platform", "platforms": ["kalshi"], "rt_station": None, "lag_s": 0}})
    assert c.plan_state["tier"] == "platform" and c.lag is None


def test_awc_confirmed_sets_type_confirmed_only_when_trader_fields_are_on_the_record():
    held = {"CYYZ": {"icao": "CYYZ", "versions": "v", "awc_confirmed": False, "type_confirmed": False}}
    apply_awc_confirmed(held, {"type": "awc_confirmed", "icao": "CYYZ", "versions": "v",
                               "awc_confirmed_at": "2026-12-07T12:03:00.000+00:00", "type_confirmed": True, "seq": 5})
    assert held["CYYZ"]["awc_confirmed"] is True and held["CYYZ"]["type_confirmed"] is True
    plain = {"CYYZ": {"icao": "CYYZ", "versions": "v", "awc_confirmed": False}}
    apply_awc_confirmed(plain, {"type": "awc_confirmed", "icao": "CYYZ", "versions": "v", "awc_confirmed_at": "x", "type_confirmed": True})
    assert "type_confirmed" not in plain["CYYZ"]  # without the opt-in the record keeps its shape
