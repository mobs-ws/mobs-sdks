"""0.20.0: the latest-record regress fix (B2), CLI / kalshi / HF support (B4), and the
opt-in trader fields. Offline: no network, no real token."""
from __future__ import annotations

import asyncio
import json
import urllib.parse

import pytest

import mobs_ws
from mobs_ws import MetarClient, merge_cli, merge_hf, merge_record
from mobs_ws.client import newer_than


def _rec(obs, versions, raw="METAR KNYC", **extra):
    return {"icao": "KNYC", "obs_time": obs, "versions": versions, "raw_metar": raw, **extra}


T1 = "2026-12-02T13:51:00+00:00"
T2 = "2026-12-02T14:51:00+00:00"


# ---------------------------------------------------------------- B2: never regress to an older report


def test_live_revision_of_an_older_report_does_not_replace_the_newer_one():
    latest = {}
    merge_record(latest, _rec(T2, f"{T2}/METAR/0", "METAR KNYC 021451Z"), live=True)
    merge_record(latest, _rec(T1, f"{T1}/METAR/1", "METAR KNYC 021351Z COR"), live=True)
    assert latest["KNYC"]["obs_time"] == T2


@pytest.mark.parametrize("live", [False, True])
def test_snapshot_replay_or_backfill_of_an_older_report_is_ignored(live):
    latest = {}
    merge_record(latest, _rec(T2, f"{T2}/METAR/0"), live=False)
    merge_record(latest, _rec(T1, f"{T1}/METAR/0"), live=live)
    assert latest["KNYC"]["obs_time"] == T2


def test_a_later_report_always_wins_even_from_a_backfill():
    latest = {}
    merge_record(latest, _rec(T1, f"{T1}/METAR/0"), live=True)
    merge_record(latest, _rec(T2, f"{T2}/METAR/0"), live=False)
    assert latest["KNYC"]["obs_time"] == T2


def test_same_obs_time_keeps_the_old_rules():
    latest = {}
    merge_record(latest, _rec(T1, "v0", "A"), live=True)
    merge_record(latest, _rec(T1, "v1", "B"), live=False)  # a resume backfill of a missed revision
    assert latest["KNYC"]["raw_metar"] == "B"
    merge_record(latest, _rec(T1, "v1", "B"), live=True)
    assert latest["KNYC"]["_live"] is True
    merge_record(latest, _rec(T1, "v1", "B"), live=False)  # same copy, cached: live is kept
    assert latest["KNYC"]["_live"] is True


def test_same_obs_time_uses_revision_when_both_carry_it():
    latest = {}
    merge_record(latest, _rec(T1, "v2", "C", revision=2), live=True)
    merge_record(latest, _rec(T1, "v1", "B", revision=1), live=False)
    assert latest["KNYC"]["raw_metar"] == "C"
    merge_record(latest, _rec(T1, "v3", "D", revision=3), live=False)
    assert latest["KNYC"]["raw_metar"] == "D"
    # revision missing on one side, or a bool, falls back to "a different versions wins".
    assert newer_than(_rec(T1, "v0", "A"), _rec(T1, "v9", "Z", revision=9)) is True
    assert newer_than(_rec(T1, "v0", "A", revision=True), _rec(T1, "v9", "Z", revision=9)) is True


def test_missing_obs_time_falls_back_to_versions():
    assert newer_than({"icao": "KNYC", "versions": "b"}, {"icao": "KNYC", "versions": "a", "obs_time": T2}) is True


def test_client_on_record_is_not_called_for_an_older_report():
    seen = []
    client = MetarClient(["KNYC"], token="t", on_record=seen.append)
    client.handle_frame({"type": "new_metar_arrived", "cached": False, "replay": False, "seq": 5,
                         "data": [_rec(T2, f"{T2}/METAR/0")]})
    client.handle_frame({"type": "new_metar_arrived", "cached": False, "replay": False, "seq": 6,
                         "data": [_rec(T1, f"{T1}/METAR/1", "COR")]})
    assert [r["obs_time"] for r in seen] == [T2]
    assert client.seq == 6  # seq still advances


# ---------------------------------------------------------------- B4: CLI, kalshi, HF


def test_channels_cover_cli_and_kalshi():
    assert mobs_ws.CHANNEL_PRODUCTS == ("metar", "hf", "datis", "cli")
    assert mobs_ws.CHANNEL_PLATFORMS == ("kalshi", "polymarket", "polymarket-us")
    assert mobs_ws.CLI_PLATFORMS == ("kalshi", "polymarket-us")
    assert mobs_ws.channel_name("cli", "Kalshi") == "mobs.cli.kalshi"
    assert mobs_ws.channel_name("CLI", "KBOS") == "mobs.cli.kbos"
    assert mobs_ws.channel_name("cli", "polymarket-us") == "mobs.cli.polymarket-us"
    assert mobs_ws.channel_name("metar", "kalshi") == "mobs.metar.kalshi"
    with pytest.raises(ValueError, match="no mobs.cli.polymarket"):
        mobs_ws.channel_name("cli", "polymarket")
    assert mobs_ws.station_url("wss://mobs.ws/v1/ws/metar", "cli", "kbos") == "https://mobs.ws/v1/cli/KBOS"
    assert "kalshi" in mobs_ws.KNOWN_PLATFORMS


def test_kalshi_metar_channel_is_not_resent_as_a_grant():
    client = MetarClient([], token="t")
    asyncio.run(client.subscribe_channels(["mobs.metar.kalshi", "mobs.cli.kalshi"]))
    client.handle_frame({"type": "subscription_updated", "icaos": [], "protocol": 4})
    client.handle_frame({"type": "subscription_updated", "icaos": ["KBOS"], "platforms": ["kalshi"],
                         "channels": ["mobs.cli.kalshi", "mobs.metar.kalshi"], "cli_icaos": ["KBOS", "KMDW"]})
    assert client.platforms == []
    assert client.held_cli == ["KBOS", "KMDW"]
    body = client.reconnect_subscribe_bodies()[0]
    assert "platform" not in body and body["channels"] == ["mobs.metar.kalshi", "mobs.cli.kalshi"]


def _cli(issuance, issued, max_f=61, date="2026-12-01"):
    return {"icao": "KBOS", "cli": "BOS", "climate_date": date, "issuance_type": issuance, "max_f": max_f,
            "issuance_time": issued}


def test_cli_frames_keep_the_newest_per_date_and_call_on_cli():
    seen = []
    client = MetarClient([], token="t", on_cli=seen.append)
    client.seq = 3
    frame = lambda rec, cached=False: {"type": "new_cli_arrived", "cached": cached, "replay": False, "seq": 99,
                                       "data": rec}
    client.handle_frame(frame(_cli("preliminary", "2026-12-01T22:00:00Z", 58)))
    client.handle_frame(frame(_cli("final", "2026-12-02T06:10:00Z", 61)))
    client.handle_frame(frame(_cli("final", "2026-12-02T06:10:00Z", 61), cached=True))  # snapshot copy
    client.handle_frame(frame(_cli("preliminary", "2026-12-01T23:00:00Z", 59)))  # late preliminary
    client.handle_frame(frame(_cli("corrected", "2026-12-02T12:00:00Z", 62)))
    client.handle_frame(frame(_cli("final", "2026-12-01T06:10:00Z", 50, date="2026-11-30"), cached=True))
    assert [(r["issuance_type"], r["max_f"]) for r in seen] == [
        ("preliminary", 58), ("final", 61), ("corrected", 62), ("final", 50)]
    assert client.cli_latest[("KBOS", "2026-12-01")]["max_f"] == 62
    assert client.seq == 3  # CLI frames are never replayed: seq is not taken from them


def test_merge_cli_rules():
    latest = {}
    assert merge_cli(latest, {"icao": "KBOS"}) is False  # no climate_date
    assert merge_cli(latest, _cli("final", "2026-12-02T06:10:00Z")) is True
    assert merge_cli(latest, _cli("final", "2026-12-02T06:10:00Z")) is False
    assert merge_cli(latest, _cli("final", "2026-12-02T06:00:00Z", 70)) is False  # older issuance
    assert merge_cli(latest, _cli("final", "2026-12-02T07:00:00Z", 61)) is True  # same-value re-issue


def test_hf_frames_keep_the_newest_reading_and_call_on_hf():
    seen = []
    client = MetarClient([], token="t", on_hf=seen.append)
    rec = {"icao": "KMDW", "obs_time": "2026-12-02T14:05:00Z", "temp_c": 1.1, "product": "hf_asos_5min",
           "official": False}
    for item in (rec, dict(rec, obs_time="2026-12-02T14:00:00Z"), rec, dict(rec, obs_time="2026-12-02T14:10:00Z")):
        client.handle_frame({"type": "new_hfmetar_arrived", "data": item})
    assert [r["obs_time"] for r in seen] == ["2026-12-02T14:05:00Z", "2026-12-02T14:10:00Z"]
    assert client.hf_latest["KMDW"]["obs_time"] == "2026-12-02T14:10:00Z"
    assert merge_hf({}, {"obs_time": "x"}) is False
    client.handle_frame({"type": "subscription_updated", "icaos": [], "hfmetar_icaos": ["kmdw"]})
    assert client.held_hf == ["KMDW"]


# ---------------------------------------------------------------- trader fields opt-in


def test_fields_on_the_handshake_and_backfill():
    plain = MetarClient(["KNYC"], token="t")
    assert "fields" not in urllib.parse.parse_qs(urllib.parse.urlsplit(plain.handshake_url()).query)
    client = MetarClient(["KNYC"], token="t", fields="Trader")
    query = urllib.parse.parse_qs(urllib.parse.urlsplit(client.handshake_url()).query)
    assert query["fields"] == ["trader"]
    assert mobs_ws.latest_url("wss://mobs.ws/v1/ws/metar", ["KNYC"], fields="trader") == (
        "https://mobs.ws/v1/metar/latest?airports=KNYC&fields=trader")
    assert mobs_ws.latest_url("wss://mobs.ws/v1/ws/metar", ["KNYC"]) == "https://mobs.ws/v1/metar/latest?airports=KNYC"
    with pytest.raises(ValueError, match='fields must be "trader" or None'):
        MetarClient(["KNYC"], token="t", fields="all")
    calls = []
    client.fetch_latest = lambda url, token, airports, **kw: calls.append(kw) or []
    client.handle_frame({"type": "resume", "resume": "none"})
    assert calls == [{"fields": "trader"}]
    plain.fetch_latest = lambda url, token, airports: calls.append("3-arg") or []  # old mocks keep working
    plain.handle_frame({"type": "resume", "resume": "none"})
    assert calls[-1] == "3-arg"


def test_set_fields_sends_subscribe_and_echo_is_held():
    class WS:
        def __init__(self):
            self.sent = []

        async def send(self, text):
            self.sent.append(json.loads(text))

    client = MetarClient(["KNYC"], token="t")
    client._ws = WS()
    asyncio.run(client.set_fields("trader"))
    asyncio.run(client.set_fields(None))
    assert client._ws.sent == [{"action": "subscribe", "fields": "trader"}, {"action": "subscribe", "fields": None}]
    client.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"], "fields": "trader"})
    assert client.held_fields == "trader"
    client.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"]})
    assert client.held_fields is None
    with pytest.raises(ValueError):
        asyncio.run(client.set_fields("x"))
