"""Python SDK 0.20.0: Plans v2 refusals, backoff, kalshi/cli, confirm-wins merge, print
classification helpers, D-ATIS keys and the early book. No server needed."""
from __future__ import annotations

import asyncio
import json
import re
import time
from pathlib import Path

import pytest

import mobs_ws
from mobs_ws import (
    DatisRecord,
    MetarClient,
    apply_awc_confirmed,
    connect_failure_code,
    drop_early_for,
    handshake_url,
    is_settlement_print,
    merge_early,
    merge_record,
    newer_than,
    parse_retry_after,
    platform_entry,
    platform_name,
    platform_slug,
    qualifier,
    refusal_info,
    retry_wait,
    should_retry,
)

ROOT = Path(__file__).resolve().parent.parent
V = "2026-12-07T14:51:00+00:00/METAR/0"
BODY = "METAR KLGA 071451Z 32010KT 10SM FEW250 07/01 A3020 RMK AO2 SLP152 T00720006"


def rec(**kw):
    out = {"icao": "KLGA", "versions": V, "obs_time": "2026-12-07T14:51:00+00:00", "raw_metar": BODY,
           "awc_confirmed": False}
    out.update(kw)
    return out


# ---- handshake refusals ---------------------------------------------------------------------------------


async def _refusal_server(status: int, headers: dict[str, str], body: dict):
    async def handler(reader, writer):
        try:
            await asyncio.wait_for(reader.read(4096), timeout=1)
        except Exception:
            pass
        payload = json.dumps(body).encode()
        head = "".join(f"{k}: {v}\r\n" for k, v in headers.items())
        writer.write(f"HTTP/1.1 {status} x\r\nContent-Type: application/json\r\n{head}Content-Length: {len(payload)}"
                     f"\r\nConnection: close\r\n\r\n".encode() + payload)
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    return server, server.sockets[0].getsockname()[1]


def _client(port: int, **kw) -> MetarClient:
    return MetarClient(["KNYC"], token="local-test-token", url=f"ws://127.0.0.1:{port}/v1/ws/metar",
                       snapshot=False, resume=False, **kw)


async def _sessions(client: MetarClient, n: int, timeout: float = 5.0) -> list:
    codes = []
    original = MetarClient._session

    async def wrapped():
        code = await original(client)
        codes.append(code)
        if len(codes) >= n:
            client.stop()
        return code

    client._session = wrapped  # type: ignore[method-assign]
    client._delay = 0.01
    await asyncio.wait_for(client.run_forever(), timeout=timeout)
    return codes


def test_409_platform_not_selected_stops_and_says_why():
    body = {"error": "platform_not_selected", "message": "Pick a platform first.", "account_url": "https://mobs.ws/account"}

    async def run():
        server, port = await _refusal_server(409, {}, body)
        try:
            client = _client(port)
            codes = await _sessions(client, 3)
            return codes, client
        finally:
            server.close()
            await server.wait_closed()

    codes, client = asyncio.run(run())
    assert codes == [4409]  # one attempt, no retry loop
    assert client.last_refusal["status"] == 409 and client.last_refusal["code"] == "platform_not_selected"
    assert client.last_error == {"type": "error", "code": "platform_not_selected", "message": "Pick a platform first.",
                                 "status": 409, "account_url": "https://mobs.ws/account"}


def test_every_refusal_sets_last_error_and_401_stops():
    async def run():
        server, port = await _refusal_server(401, {}, {"error": "unauthorized", "message": "a valid API key is required"})
        try:
            client = _client(port)
            return await _sessions(client, 2), client
        finally:
            server.close()
            await server.wait_closed()

    codes, client = asyncio.run(run())
    assert codes == [4403] and client.last_refusal["status"] == 401
    assert client.last_error["code"] == "unauthorized" and client.last_error["status"] == 401


def test_close_codes_and_should_retry():
    assert not should_retry(mobs_ws.CLOSE_AUTH) and not should_retry(mobs_ws.CLOSE_PLATFORM_NOT_SELECTED)
    assert should_retry(1006) and should_retry(1013) and should_retry(None)
    assert connect_failure_code(OSError()) == 1006


@pytest.mark.parametrize("status,code", [(429, "rate_limited"), (503, "unavailable"), (503, "lag_unavailable")])
def test_429_and_503_retry_and_remember_retry_after(status, code):
    async def run():
        server, port = await _refusal_server(status, {"Retry-After": "0.4"}, {"error": code, "message": "m"})
        try:
            client = _client(port)
            started = time.monotonic()
            codes = await _sessions(client, 2)
            return codes, client, time.monotonic() - started
        finally:
            server.close()
            await server.wait_closed()

    codes, client, elapsed = asyncio.run(run())
    assert codes == [1006, 1006]
    assert client.last_refusal["retry_after_s"] == 0.4 and client.last_refusal["code"] == code
    assert elapsed >= 0.4  # the 10 ms backoff alone would have retried at once


def test_retry_wait_honours_retry_after_only_on_429_and_503_and_adds_jitter():
    zero, one = (lambda: 0.0), (lambda: 1.0)
    assert retry_wait(1.0, {"status": 503, "retry_after_s": 30.0}, rand=zero) == 30.0
    assert retry_wait(1.0, {"status": 503, "retry_after_s": 30.0}, rand=one) == 37.5  # + a quarter
    assert retry_wait(1.0, {"status": 503, "retry_after_s": 2.0}, rand=one) == 3.0  # + at least 1 s
    assert retry_wait(100.0, {"status": 429, "retry_after_s": 30.0}, rand=zero) == 100.0
    assert retry_wait(1.0, {"status": 409, "retry_after_s": 30.0}) == 1.0
    assert retry_wait(1.0, {"status": 502, "retry_after_s": 30.0}) == 1.0
    assert retry_wait(1.0, None) == 1.0 and retry_wait(1.0, {"status": 503, "retry_after_s": None}) == 1.0
    assert 30.0 <= retry_wait(1.0, {"status": 503, "retry_after_s": 30.0}) <= 37.5


def test_parse_retry_after():
    assert parse_retry_after("30") == 30.0 and parse_retry_after(" 5 ") == 5.0 and parse_retry_after(2) == 2.0
    assert parse_retry_after("100000") == mobs_ws.MAX_RETRY_AFTER_S
    for bad in (None, "", "soon", "Wed, 21 Oct 2026 07:28:00 GMT", "-3", "nan"):
        assert parse_retry_after(bad) is None


def test_refusal_info_prefers_the_header_then_the_body():
    class Response:
        status_code = 503
        headers = {"Retry-After": "12"}
        body = json.dumps({"error": "unavailable", "message": "x", "retry_after_s": 30}).encode()

    from websockets.exceptions import InvalidStatus

    info = refusal_info(InvalidStatus(Response()))
    assert info["retry_after_s"] == 12.0 and info["status"] == 503 and info["code"] == "unavailable"
    Response.headers = {}
    assert refusal_info(InvalidStatus(Response()))["retry_after_s"] == 30.0
    Response.body = b"<html>"
    assert refusal_info(InvalidStatus(Response()))["code"] is None
    assert refusal_info(OSError()) is None

    class Odd:
        status_code = 503
        body = b'{"error": 5, "message": ["x"]}'

        class headers:
            @staticmethod
            def get_all(name):
                raise RuntimeError("two values")

    odd = refusal_info(InvalidStatus(Odd()))
    assert odd["status"] == 503 and odd["code"] is None and odd["message"] is None and odd["retry_after_s"] is None


# ---- kalshi, cli, codes, slugs ---------------------------------------------------------------------------


def test_kalshi_cli_and_the_v2_error_codes():
    assert mobs_ws.CHANNEL_PRODUCTS == ("metar", "hf", "datis", "cli")
    assert mobs_ws.CHANNEL_PLATFORMS == ("polymarket", "polymarket-us", "kalshi")
    assert "kalshi" in mobs_ws.KNOWN_PLATFORMS
    assert mobs_ws.channel_name("metar", "Kalshi") == "mobs.metar.kalshi"
    assert mobs_ws.channel_name("cli", "KNYC") == "mobs.cli.knyc"
    assert mobs_ws.station_url("wss://mobs.ws/v1/ws/metar", "cli", "knyc") == "https://mobs.ws/v1/cli/KNYC"
    assert {"lag_unavailable", "platform_not_selected", "not_in_plan"} <= mobs_ws.ERROR_CODES


def test_platform_slug_helpers():
    assert platform_slug("polymarket") == "polymarket_com" and platform_slug("polymarket_com") == "polymarket_com"
    assert platform_slug("Polymarket-US") == "polymarket_us" and platform_slug("polymarket_us") == "polymarket_us"
    assert platform_slug("kalshi") == "kalshi"
    assert platform_name("polymarket_com") == "polymarket" and platform_name("polymarket_us") == "polymarket-us"
    assert platform_name("kalshi") == "kalshi"
    for bad in ("coinbase", "", "polymarket.com"):
        with pytest.raises(ValueError):
            platform_slug(bad)


def test_a_kalshi_platform_channel_is_not_resent_as_a_grant():
    client = MetarClient(["KNYC"], token="t", url="ws://127.0.0.1:9/v1/ws/metar")
    client.channels = ["mobs.metar.kalshi"]
    client.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"], "platforms": ["kalshi"]})
    client.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"], "platforms": ["kalshi"]})
    assert client.platforms == []


# ---- the confirm-wins merge -------------------------------------------------------------------------------


def test_a_confirmed_copy_beats_an_unconfirmed_one_and_never_the_reverse():
    latest: dict = {}
    merge_record(latest, rec(awc_confirmed=True, source="awc"), live=True)
    merge_record(latest, rec(raw_metar=BODY + " X", source="national"), live=True)  # later, but not confirmed
    assert latest["KLGA"]["awc_confirmed"] is True and latest["KLGA"]["source"] == "awc"
    held = {}
    merge_record(held, rec(source="national"), live=True)
    merge_record(held, rec(awc_confirmed=True, source="awc", raw_metar=BODY + " Y"), live=False)  # cached but confirmed
    assert held["KLGA"]["source"] == "awc"


def test_later_frame_wins_at_equal_confirmation_and_cached_never_replaces_live():
    assert newer_than(rec(_live=True), rec(_live=True))  # a later live frame is an update
    assert not newer_than(rec(_live=False), rec(_live=True))
    assert newer_than(rec(_live=True), rec(_live=False))
    assert newer_than(rec(_live=False), rec(_live=False))  # equal level: the later frame wins
    assert newer_than(rec(versions="2026-12-07T14:51:00+00:00/METAR/1"), rec())  # a new versions
    assert not newer_than(rec(_live=False, raw_metar="other"), rec(_live=True))  # cached never beats live


def test_the_awc_copy_after_awc_confirmed_replaces_the_stored_copy_and_keeps_classification():
    client = MetarClient(["KLGA"], token="t", url="ws://127.0.0.1:9/v1/ws/metar")
    seen = []
    client.on_record = seen.append
    first = rec(print_class="experimental", platforms_class={"polymarket": {"settlement_print": False, "qualifier": "awaiting_awc"}})
    client.handle_frame({"type": "new_metar_arrived", "cached": False, "replay": False, "seq": 1, "data": [first]})
    client.handle_frame({"type": "awc_confirmed", "icao": "KLGA", "versions": V, "awc_confirmed_at": "t", "seq": 2})
    second = rec(awc_confirmed=True, source="awc", print_class="routine_metar",
                 platforms_class={"polymarket": {"settlement_print": True}})
    client.handle_frame({"type": "new_metar_arrived", "cached": False, "replay": False, "seq": 3, "data": [second]})
    held = client.latest["KLGA"]
    assert held["print_class"] == "routine_metar" and is_settlement_print(held, "polymarket") is True
    assert qualifier(held, "polymarket") is None and len(seen) == 3 and client.seq == 3


def test_awc_confirmed_leaves_print_classification_alone():
    latest = {"KLGA": rec(print_class="experimental", platforms_class={"polymarket": {"settlement_print": False}})}
    apply_awc_confirmed(latest, {"icao": "KLGA", "versions": V, "awc_confirmed_at": "t",
                                 "print_class": "routine_metar", "platforms_class": {"polymarket": {"settlement_print": True}}})
    assert latest["KLGA"]["awc_confirmed"] is True and latest["KLGA"]["print_class"] == "experimental"
    assert is_settlement_print(latest["KLGA"], "polymarket") is False


def test_a_replayed_awc_copy_after_a_reconnect_updates_the_held_record():
    client = MetarClient(["KLGA"], token="t", url="ws://127.0.0.1:9/v1/ws/metar")
    first = rec(source="national", print_class="experimental",
                platforms_class={"polymarket": {"settlement_print": False, "qualifier": "awaiting_awc"}})
    client.handle_frame({"type": "new_metar_arrived", "cached": False, "replay": False, "seq": 1, "data": [first]})
    client.latest["KLGA"]["_live"] = False  # what opening a new socket does to held records
    client.handle_frame({"type": "awc_confirmed", "icao": "KLGA", "versions": V, "awc_confirmed_at": "t", "seq": 2})
    awc = rec(awc_confirmed=True, source="awc", print_class="routine_metar", platforms_class={"polymarket": {"settlement_print": True}})
    seen = []
    client.on_record = seen.append
    client.handle_frame({"type": "new_metar_arrived", "cached": False, "replay": True, "seq": 3, "data": [awc]})
    held = client.latest["KLGA"]
    assert held["source"] == "awc" and is_settlement_print(held, "polymarket") is True and len(seen) == 1 and client.seq == 3


def test_a_snapshot_on_a_new_socket_updates_a_record_held_from_the_old_one():
    held = {}
    merge_record(held, rec(source="national"), live=True)
    held["KLGA"]["_live"] = False  # a new socket opened
    merge_record(held, rec(source="awc", awc_confirmed=True, raw_metar=BODY + " AWC"), live=False)
    assert held["KLGA"]["source"] == "awc"
    # ... but within one socket a cached frame never replaces a live one, whatever its text
    live_held = {}
    merge_record(live_held, rec(source="national"), live=True)
    merge_record(live_held, rec(source="x", raw_metar="different text"), live=False)
    assert live_held["KLGA"]["source"] == "national"


def test_a_cached_row_of_the_same_report_keeps_fields_it_lacks():
    held = {}
    merge_record(held, rec(parsed={"temp_c": 7}), live=True)
    held["KLGA"]["_live"] = False
    merge_record(held, rec(awc_confirmed=True), live=False)  # a REST row: confirmed, no per-socket fields
    assert held["KLGA"]["awc_confirmed"] is True and held["KLGA"]["parsed"] == {"temp_c": 7}


def test_the_client_marks_held_records_cached_when_a_socket_opens():
    import mobs_ws.client as c

    assert "held[\"_live\"] = False" in Path(c.__file__).read_text()


# ---- print classification helpers -------------------------------------------------------------------------


def test_is_settlement_print_and_qualifier_read_defensively():
    record = {"platforms_class": {"polymarket": {"settlement_print": True},
                                  "polymarket-us": {"settlement_print": False, "qualifier": "speci"},
                                  "kalshi": {"settlement_print": False}}}
    assert is_settlement_print(record, "polymarket") is True and is_settlement_print(record, "polymarket_com") is True
    assert is_settlement_print(record, "polymarket-us") is False and is_settlement_print(record, "polymarket_us") is False
    assert qualifier(record, "polymarket-us") == "speci" and qualifier(record, "polymarket") is None
    assert qualifier(record, "kalshi") is None
    assert platform_entry(record, "kalshi") == {"settlement_print": False}
    for empty in (None, {}, {"platforms_class": None}, {"platforms_class": []}, {"platforms_class": {}},
                  {"platforms_class": {"polymarket": "x"}}, {"platforms_class": {"polymarket": {"settlement_print": "yes"}}}):
        assert is_settlement_print(empty, "polymarket") is None and qualifier(empty, "polymarket") is None
    assert is_settlement_print(record, "coinbase") is None and qualifier(record, "coinbase") is None


# ---- D-ATIS keys -------------------------------------------------------------------------------------------


def test_datis_record_print_class_and_platforms_class_round_trip():
    row = {"icao": "KJFK", "type": "combined", "letter": "A", "issued_at": "2026-12-07T14:51:00+00:00",
           "datis_time": "071451", "text": "t", "arrived_at": "a", "source": "swim", "source_time": None,
           "revision": 0, "versions": "v", "print_class": "datis", "platforms_class": {"kalshi": {"settlement_print": False}}}
    record = DatisRecord.from_dict(row)
    assert record.print_class == "datis" and record.platforms_class == {"kalshi": {"settlement_print": False}}
    assert record.to_dict() == row and list(record.to_dict())[-2:] == ["print_class", "platforms_class"]
    plain = {k: v for k, v in row.items() if k not in ("print_class", "platforms_class")}
    bare = DatisRecord.from_dict(plain)
    assert bare.print_class is None and bare.platforms_class is None and bare.to_dict() == plain
    junk = DatisRecord.from_dict({**plain, "print_class": 5, "platforms_class": "x"})
    assert junk.print_class is None and junk.platforms_class is None
    assert is_settlement_print(record.to_dict(), "kalshi") is False


# ---- the early book -----------------------------------------------------------------------------------------


def early(**kw):
    out = {"icao": "CYYZ", "raw_metar": "METAR CYYZ 071200Z 03006KT", "obs_time": "2026-12-07T12:00:00+00:00",
           "report_type": "METAR", "early_versions": "early:2026-12-07T12:00:00+00:00/METAR/0",
           "print_class": "experimental", "platforms_class": {"polymarket": {"settlement_print": False}}}
    out.update(kw)
    return out


def test_the_handshake_carries_early_only_when_asked():
    assert "early" not in handshake_url("wss://mobs.ws/v1/ws/metar", ["CYYZ"])
    assert "early=experimental" in handshake_url("wss://mobs.ws/v1/ws/metar", ["CYYZ"], early=True)
    client = MetarClient(["CYYZ"], token="t", url="wss://mobs.ws/v1/ws/metar", early=True)
    assert "early=experimental" in client.handshake_url()
    assert "early" not in MetarClient(["CYYZ"], token="t", url="wss://mobs.ws/v1/ws/metar").handshake_url()


def test_early_prints_go_to_the_early_book_never_to_latest():
    client = MetarClient(["CYYZ"], token="t", url="ws://127.0.0.1:9/v1/ws/metar", early=True)
    seen, plain = [], []
    client.on_early, client.on_record = seen.append, plain.append
    client.handle_frame({"type": "subscription_updated", "icaos": ["CYYZ"], "early": "experimental"})
    assert client.early_on is True
    client.handle_frame({"type": "early_metar_arrived", "cached": False, "replay": False, "seq": 4, "early": early()})
    assert client.latest == {} and plain == [] and client.seq == 4
    assert client.early_latest["CYYZ"]["print_class"] == "experimental" and len(seen) == 1
    client.handle_frame({"type": "early_metar_arrived", "cached": False, "replay": False, "seq": 5, "early": early()})
    assert len(seen) == 1  # the same early_versions is not an update
    amended = early(early_versions="early:2026-12-07T12:00:00+00:00/METAR/1", supersedes_early="early:2026-12-07T12:00:00+00:00/METAR/0",
                    raw_metar="METAR CYYZ 071200Z 03006KT AMD")
    client.handle_frame({"type": "early_metar_arrived", "cached": False, "replay": False, "seq": 6, "early": amended})
    assert client.early_latest["CYYZ"]["supersedes_early"] and len(seen) == 2 and client.seq == 6
    client.handle_frame({"type": "early_metar_arrived", "cached": False, "replay": False, "seq": 7,
                         "early": early(obs_time="2026-12-07T11:00:00+00:00", early_versions="early:old")})
    assert client.early_latest["CYYZ"]["supersedes_early"]  # an older obs_time never replaces


def test_the_official_print_retires_the_early_copy_and_a_later_early_survives():
    book = {"CYYZ": early()}
    assert drop_early_for(book, {"icao": "CYYZ", "obs_time": "2026-12-07T11:00:00+00:00"}) is False and book
    assert drop_early_for(book, {"icao": "CYYZ", "obs_time": "2026-12-07T12:00:00+00:00"}) is True and not book
    assert merge_early(book, early()) is True and merge_early(book, {"raw_metar": "x"}) is False
    client = MetarClient(["CYYZ"], token="t", url="ws://127.0.0.1:9/v1/ws/metar", early=True)
    client.handle_frame({"type": "subscription_updated", "icaos": ["CYYZ"], "early": "experimental"})
    client.handle_frame({"type": "early_metar_arrived", "cached": False, "replay": False, "seq": 1, "early": early()})
    official = {"icao": "CYYZ", "versions": "2026-12-07T12:00:00+00:00/METAR/0", "obs_time": "2026-12-07T12:00:00+00:00",
                "raw_metar": "METAR CYYZ 071200Z 03006KT", "awc_confirmed": True}
    client.handle_frame({"type": "new_metar_arrived", "cached": False, "replay": False, "seq": 2, "data": [official]})
    assert client.early_latest == {} and client.latest["CYYZ"]["awc_confirmed"] is True


def test_early_book_edge_cases():
    client = MetarClient(["CYYZ"], token="t", url="ws://127.0.0.1:9/v1/ws/metar", early=True)
    seen = []
    client.on_early = seen.append
    official = {"icao": "CYYZ", "versions": "v", "obs_time": "2026-12-07T12:00:00+00:00", "report_type": "METAR",
                "raw_metar": "METAR CYYZ", "awc_confirmed": True}
    client.handle_frame({"type": "new_metar_arrived", "cached": False, "replay": False, "seq": 1, "data": [official]})
    # an early print (e.g. a national amendment) for a report that is already official is stale
    client.handle_frame({"type": "early_metar_arrived", "cached": False, "replay": False, "seq": 2,
                         "early": early(supersedes_early="x", early_versions="early:b")})
    assert client.early_latest == {} and seen == []
    # a cached early frame does not advance seq; a newer-obs early print is kept
    client.handle_frame({"type": "early_metar_arrived", "cached": True, "replay": False, "seq": 90,
                         "early": early(obs_time="2026-12-07T13:00:00+00:00", early_versions="early:c")})
    assert client.seq == 2 and "CYYZ" in client.early_latest
    # a later SPECI does not retire the early METAR; a later METAR does
    speci = {"icao": "CYYZ", "versions": "s", "obs_time": "2026-12-07T13:07:00+00:00", "report_type": "SPECI"}
    client.handle_frame({"type": "new_metar_arrived", "cached": False, "replay": False, "seq": 3, "data": [speci]})
    assert "CYYZ" in client.early_latest
    # a resume refetch retires it too
    client._apply_resume([{"icao": "CYYZ", "versions": "m", "obs_time": "2026-12-07T13:00:00+00:00", "report_type": "METAR"}])
    assert client.early_latest == {}
    # a late older amendment cannot step back
    book = {}
    merge_early(book, early(early_versions="early:1"))
    merge_early(book, early(early_versions="early:2", supersedes_early="early:1"))
    assert merge_early(book, early(early_versions="early:1")) is False and book["CYYZ"]["early_versions"] == "early:2"


def test_a_refused_early_opt_in_does_not_reset_datis_support():
    client = MetarClient(["KJFK"], token="t", url="ws://127.0.0.1:9/v1/ws/metar", datis=["KJFK"], early=True)
    client.handle_frame({"type": "subscription_updated", "icaos": ["KJFK"], "datis_icaos": ["KJFK"], "datis_types": ["combined"]})
    assert client.datis_supported is True
    client.handle_frame({"type": "error", "code": "unavailable", "message": "early prints are not on"})
    assert client.datis_supported is True and client.held_datis == ["KJFK"]


def test_the_datis_record_is_still_hashable_with_print_classification():
    row = {"icao": "KJFK", "type": "combined", "letter": "A", "issued_at": "i", "text": "t", "arrived_at": "a",
           "source": "swim", "revision": 0, "versions": "v", "platforms_class": {"kalshi": {"settlement_print": False}}}
    record = DatisRecord.from_dict(row)
    assert hash(record) == hash(DatisRecord.from_dict(row)) and len({record, DatisRecord.from_dict(row)}) == 1


def test_the_early_book_clears_when_the_server_stops_echoing_the_opt_in():
    client = MetarClient(["CYYZ"], token="t", url="ws://127.0.0.1:9/v1/ws/metar", early=True)
    client.handle_frame({"type": "subscription_updated", "icaos": ["CYYZ"], "early": "experimental"})
    client.handle_frame({"type": "early_metar_arrived", "cached": False, "replay": False, "seq": 1, "early": early()})
    client.handle_frame({"type": "subscription_updated", "icaos": ["CYYZ"]})
    assert client.early_on is False and client.early_latest == {}


def test_set_early_sends_the_subscribe_and_is_kept_for_reconnects():
    sent = []

    class Ws:
        async def send(self, text):
            sent.append(json.loads(text))

    async def run():
        client = MetarClient(["CYYZ"], token="t", url="wss://mobs.ws/v1/ws/metar")
        client._ws = Ws()
        await client.set_early(True)
        assert "early=experimental" in client.handshake_url()
        client.early_latest["CYYZ"] = early()
        await client.set_early(False)
        assert client.early_latest == {} and "early" not in client.handshake_url()

    asyncio.run(run())
    assert sent == [{"action": "subscribe", "early": "experimental"}, {"action": "subscribe", "early": None}]


# ---- package hygiene ------------------------------------------------------------------------------------------


def test_version_and_exports():
    assert mobs_ws.__version__ == "0.21.0"
    for name in mobs_ws.__all__:
        assert hasattr(mobs_ws, name), name
    assert len(set(mobs_ws.__all__)) == len(mobs_ws.__all__)
    for name in ("is_settlement_print", "qualifier", "platform_slug", "platform_name", "refusal_info", "merge_early"):
        assert name in mobs_ws.__all__


def test_no_forbidden_words_or_internal_names_in_the_python_package():
    banned = ["de" + "layed", "metar" + r"\." + "ws", "metar" + "ws", "m" + "gm", "k" + "ma", "ko" + "rea", r"\$\s?\d"]
    pattern = re.compile("|".join(banned), re.I)
    for path in [*(ROOT / "src").rglob("*.py"), *(ROOT / "tests").rglob("*.py"), ROOT / "pyproject.toml", ROOT / "README.md", ROOT.parent / "CHANGELOG.md",
                 ROOT.parent / "README.md", ROOT.parent / "js" / "README.md"]:
        text = path.read_text(encoding="utf-8")
        text = text.replace("https://mobs.ws", "").replace("mobs.ws", "")
        hits = [m.group(0) for m in pattern.finditer(text)]
        assert not hits, (path.name, hits)
