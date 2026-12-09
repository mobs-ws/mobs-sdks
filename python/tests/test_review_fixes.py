"""Fixes from the 0.20.0 read-only review (sdk-020-review.md): reconnect snapshots do not re-fire on_record, reports
older than latest reach on_revision, last_early_error housekeeping. No server needed."""
from __future__ import annotations

from mobs_ws import MetarClient, merge_early

T1 = "2026-12-07T14:51:00+00:00"
T2 = "2026-12-07T14:56:00+00:00"
V1 = f"{T1}/METAR/0"
V2 = f"{T2}/SPECI/0"


def rec(obs, versions, **kw):
    out = {"icao": "KLGA", "raw_metar": f"METAR KLGA {obs}", "obs_time": obs, "report_type": "METAR", "versions": versions,
           "awc_confirmed": False, "ingest_age_s": 4}
    out.update(kw)
    return out


def frame(data, seq, *, cached=False, replay=False):
    return {"type": "new_metar_arrived", "cached": cached, "replay": replay, "seq": seq, "data": [data]}


def reopen(client):
    """What a new socket does to held records (client._session)."""
    for held in client.latest.values():
        held["_live"] = False
    for bucket in client.older.values():
        for held in bucket.values():
            held["_live"] = False


def make():
    seen, revised = [], []
    client = MetarClient(["KLGA"], token="t", url="ws://127.0.0.1:9/v1/ws/metar", on_record=seen.append, on_revision=revised.append)
    return client, seen, revised


def test_a_reconnect_snapshot_of_the_held_report_does_not_fire_on_record_and_keeps_ingest_age():
    client, seen, _ = make()
    client.handle_frame(frame(rec(T1, V1), 1))
    assert len(seen) == 1 and seen[0]["ingest_age_s"] == 4
    reopen(client)
    client.handle_frame(frame(rec(T1, V1, ingest_age_s=None), 1, cached=True))
    assert len(seen) == 1
    assert client.latest["KLGA"]["ingest_age_s"] == 4
    # the same snapshot with news (AWC has confirmed it meanwhile) is a change and fires once
    reopen(client)
    client.handle_frame(frame(rec(T1, V1, ingest_age_s=None, awc_confirmed=True), 1, cached=True))
    assert len(seen) == 2 and seen[-1]["awc_confirmed"] is True and seen[-1]["ingest_age_s"] == 4


def test_the_awc_copy_of_an_earlier_report_after_a_speci_reaches_on_revision_not_on_record():
    client, seen, revised = make()
    client.handle_frame(frame(rec(T1, V1), 1))  # the routine METAR, unconfirmed
    client.handle_frame(frame(rec(T2, V2, report_type="SPECI"), 2))  # a SPECI becomes latest
    assert [r["versions"] for r in seen] == [V1, V2] and client.latest["KLGA"]["versions"] == V2
    assert V1 in {r["versions"] for r in client.older["KLGA"].values()}
    # AWC confirms the earlier report: latest is the SPECI, so the confirm is applied to the earlier record
    client.handle_frame({"type": "awc_confirmed", "icao": "KLGA", "versions": V1, "awc_confirmed_at": "x", "seq": 3})
    assert [r["awc_confirmed"] for r in revised] == [True] and revised[-1]["versions"] == V1
    # AWC's own copy follows (same versions, older obs_time): delivered, latest and on_record untouched
    copy = rec(T1, V1, awc_confirmed=True, source="awc", platforms_class={"polymarket": {"settlement_print": True}})
    client.handle_frame(frame(copy, 4))
    assert revised[-1]["source"] == "awc" and revised[-1]["platforms_class"]["polymarket"]["settlement_print"] is True
    assert client.latest["KLGA"]["versions"] == V2 and len(seen) == 2
    n = len(revised)
    client.handle_frame(frame(copy, 4, replay=True))  # the same copy again is not news
    assert len(revised) == n


def test_a_late_cor_of_an_older_report_reaches_on_revision_and_never_moves_latest():
    client, seen, revised = make()
    client.handle_frame(frame(rec(T1, V1), 1))
    client.handle_frame(frame(rec(T2, V2, report_type="SPECI"), 2))
    cor = rec(T1, f"{T1}/METAR/1", raw_metar="METAR KLGA COR", revision=1, cor=True)
    client.handle_frame(frame(cor, 3))
    assert client.latest["KLGA"]["versions"] == V2 and len(seen) == 2
    assert [r["versions"] for r in revised] == [f"{T1}/METAR/1"]
    assert client.seq == 3


def test_older_book_is_bounded_per_station():
    client, _, _ = make()
    for minute in range(40):
        obs = f"2026-12-07T14:{minute:02d}:00+00:00"
        client.handle_frame(frame(rec(obs, f"{obs}/METAR/0"), minute + 1))
    assert len(client.older["KLGA"]) <= 12 and client.latest["KLGA"]["obs_time"].endswith("14:39:00+00:00")


def test_last_early_error_clears_when_the_opt_in_is_echoed_and_does_not_touch_datis():
    client = MetarClient(["KJFK"], token="t", url="ws://127.0.0.1:9/v1/ws/metar", early=True)
    client.datis_supported = False
    refusal = {"type": "error", "code": "unavailable", "message": "Direct feeds (experimental) are not available on this server"}
    client.handle_frame(refusal)
    assert client.last_early_error == refusal and client.datis_supported is False
    client.handle_frame({"type": "subscription_updated", "icaos": ["KJFK"], "early": "experimental"})
    assert client.last_early_error is None and client.last_error == refusal


def test_an_early_print_without_obs_time_is_never_kept():
    book = {}
    assert merge_early(book, {"icao": "CYYZ", "raw_metar": "METAR CYYZ", "early_versions": "early:x", "obs_time": None}) is False
    assert book == {}
