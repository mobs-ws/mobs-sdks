"""Self-contained unit tests for the mobs-ws Python client (no MOBS server needed)."""
from __future__ import annotations

import asyncio
import socket
import tomllib
from pathlib import Path

import pytest

import mobs_ws
from mobs_ws import (
    MetarClient,
    apply_awc_confirmed,
    handshake_url,
    latest_url,
    merge_record,
    resolve_token,
    should_retry,
)

PKG = Path(__file__).resolve().parent.parent


def test_metadata_is_publish_ready():
    data = tomllib.loads((PKG / "pyproject.toml").read_text())
    project = data["project"]
    assert project["name"] == "mobs-ws"
    assert project["version"] == mobs_ws.__version__
    assert project["dependencies"] == ["websockets>=17.3"]
    assert project["license"] == "MIT"
    assert project["urls"]["Repository"] == "https://github.com/mobs-ws/mobs-sdks"
    assert (PKG / "LICENSE").is_file()


def test_token_comes_from_caller_or_env(monkeypatch):
    monkeypatch.delenv("MOBS_TOKEN", raising=False)
    with pytest.raises(ValueError, match="MOBS_TOKEN"):
        resolve_token(None)
    with pytest.raises(ValueError, match="MOBS_TOKEN"):
        resolve_token("")
    monkeypatch.setenv("MOBS_TOKEN", "from-env")
    assert resolve_token(None) == "from-env"
    assert resolve_token("from-caller") == "from-caller"


def test_merge_confirm_and_unknown_types():
    latest = {}
    merge_record(latest, {"icao": "KNYC", "versions": "v0", "obs_time": "t", "raw_metar": "A"}, live=False)
    assert latest["KNYC"]["raw_metar"] == "A"
    merge_record(latest, {"icao": "KNYC", "versions": "v1", "obs_time": "t", "raw_metar": "B"}, live=True)
    assert latest["KNYC"]["raw_metar"] == "B"
    apply_awc_confirmed(latest, {"icao": "KNYC", "versions": "v1", "awc_confirmed_at": "t1"})
    assert latest["KNYC"]["awc_confirmed"] is True and latest["KNYC"]["awc_confirmed_at"] == "t1"
    apply_awc_confirmed(latest, {"icao": "KNYC", "versions": "v1", "awc_confirmed_at": "t2"})
    assert latest["KNYC"]["awc_confirmed_at"] == "t2"
    apply_awc_confirmed(latest, {"icao": "KNYC", "versions": "v9", "awc_confirmed_at": "nope"})
    assert latest["KNYC"]["awc_confirmed_at"] == "t2"
    client = MetarClient(["KNYC"], token="YOUR_API_KEY", url="ws://127.0.0.1:9/v1/ws/metar")
    client.latest = latest
    client.handle_frame({"type": "not_a_real_type", "seq": 99})
    assert latest["KNYC"]["awc_confirmed_at"] == "t2"
    assert should_retry(4008) and not should_retry(4403)
    url = handshake_url("wss://mobs.ws/v1/ws/metar", ["KNYC"], snapshot=True, since_seq=4, boot_id="abcd")
    assert "snapshot=true" in url and "since_seq=4" in url and "boot_id=abcd" in url
    assert latest_url("wss://mobs.ws/v1/ws/metar", ["KNYC"]).startswith("https://mobs.ws/v1/metar/latest")


def test_seq_advances_only_from_received_replay_or_live():
    client = MetarClient(["KNYC"], token="YOUR_API_KEY", url="ws://127.0.0.1:9/v1/ws/metar")
    client.seq = 2
    client.handle_frame(
        {"type": "subscription_updated", "icaos": ["KNYC"], "boot_id": "boot", "seq": 80, "resume": "full", "replayed": 80}
    )
    assert client.boot_id == "boot"
    assert client.seq == 2
    rec = {"icao": "KNYC", "versions": "v1", "obs_time": "t", "raw_metar": "A"}
    client.handle_frame({"type": "new_metar_arrived", "cached": False, "replay": True, "seq": 5, "data": [rec]})
    assert client.seq == 5
    client.handle_frame({"type": "new_metar_arrived", "cached": True, "replay": False, "seq": 80, "data": [rec]})
    assert client.seq == 5
    client.handle_frame({"type": "new_metar_arrived", "cached": False, "replay": False, "seq": 6, "data": [rec]})
    assert client.seq == 6
    client.handle_frame({"type": "awc_confirmed", "icao": "KNYC", "versions": "v1", "awc_confirmed_at": "t", "seq": 7})
    assert client.seq == 7


def _closed_port() -> int:
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


async def _http_status_server(status: int):
    async def handler(reader, writer):
        try:
            await asyncio.wait_for(reader.read(4096), timeout=1)
        except Exception:
            pass
        try:
            writer.write(f"HTTP/1.1 {status} test\r\nConnection: close\r\n\r\n".encode())
            await writer.drain()
            writer.close()
            await writer.wait_closed()
        except Exception:
            pass

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    return server, server.sockets[0].getsockname()[1]


async def _run_counted(client: MetarClient, n: int, timeout: float = 5) -> list[int | None]:
    codes: list[int | None] = []
    original = MetarClient._session

    async def wrapped(_self=client):
        code = await original(_self)
        codes.append(code)
        if len(codes) >= n:
            _self.stop()
        return code

    client._session = wrapped  # type: ignore[method-assign]
    client._delay = 0.01
    await asyncio.wait_for(client.run_forever(), timeout=timeout)
    return codes


def _client(url: str) -> MetarClient:
    return MetarClient(["KNYC"], token="local-test-token", url=url, snapshot=False, resume=False)


def test_connect_refused_502_and_401_do_not_escape_run_forever():
    async def run():
        codes = await _run_counted(_client(f"ws://127.0.0.1:{_closed_port()}/v1/ws/metar"), 2)
        assert codes[0] == 1006 and len(codes) >= 2

        server, port = await _http_status_server(502)
        try:
            codes = await _run_counted(_client(f"ws://127.0.0.1:{port}/v1/ws/metar"), 2)
            assert codes[0] == 1006 and len(codes) >= 2
        finally:
            server.close()
            await server.wait_closed()

        server, port = await _http_status_server(401)
        try:
            codes = await _run_counted(_client(f"ws://127.0.0.1:{port}/v1/ws/metar"), 2)
            assert codes == [4403]
        finally:
            server.close()
            await server.wait_closed()

    asyncio.run(run())


def test_connect_asyncio_timeout_backs_off(monkeypatch):
    class _Boom:
        async def __aenter__(self):
            raise asyncio.TimeoutError()

        async def __aexit__(self, *_exc):
            return None

    monkeypatch.setattr("mobs_ws.client.connect", lambda *_a, **_k: _Boom())

    async def run():
        codes = await _run_counted(_client("ws://127.0.0.1:9/v1/ws/metar"), 2)
        assert codes[0] == 1006 and len(codes) >= 2

    asyncio.run(run())


def test_version_is_0180():
    assert mobs_ws.__version__ == "0.20.0"
    assert mobs_ws.MAX_GRANTS == 10
    assert "invalid_region" in mobs_ws.ERROR_CODES
    assert "unknown_platform" in mobs_ws.ERROR_CODES
    assert "too_many_grants" in mobs_ws.ERROR_CODES
    assert {"forbidden", "unavailable"} <= mobs_ws.ERROR_CODES
    assert mobs_ws.DATIS_TYPES == ("combined", "arr", "dep")
    assert mobs_ws.KNOWN_PLATFORMS == frozenset({"kalshi", "polymarket_com", "polymarket_us"})  # kalshi: 0.20.0


def test_subscribe_body_matches_wire_format():
    client = MetarClient(["klga"], token="YOUR_API_KEY")
    box = {"south": 40.0, "west": -75.0, "north": 41.5, "east": -73.0}
    body = client.subscribe_body(
        ["klga"],
        state="ny",
        bbox=box,
        platform="POLYMARKET_COM",
        snapshot=True,
        filter={"speci": True},
    )
    assert body == {
        "action": "subscribe",
        "icaos": ["KLGA"],
        "state": "NY",
        "bbox": box,
        "platform": "polymarket_com",
        "snapshot": True,
        "filter": {"speci": True},
    }


def test_grant_reconnect_sends_since_seq_and_grants():
    client = MetarClient(
        [],
        token="YOUR_API_KEY",
        platform="polymarket_com",
        state="NY",
        snapshot=True,
        resume=True,
    )
    assert client.has_grants()
    url = client.handshake_url()
    assert "since_seq=" not in url
    assert "boot_id=" not in url
    client.seq = 12
    client.boot_id = "boot"
    bodies = client.reconnect_subscribe_bodies()
    assert len(bodies) == 1
    assert bodies[0]["action"] == "subscribe"
    assert bodies[0]["state"] == "NY"
    assert bodies[0]["platform"] == "polymarket_com"
    assert bodies[0]["since_seq"] == 12
    assert bodies[0]["boot_id"] == "boot"
    assert bodies[0]["snapshot"] is True


def test_grant_reconnect_extra_states_restored_by_snapshot():
    client = MetarClient(
        [],
        token="YOUR_API_KEY",
        platform="polymarket_us",
        state="NY",
        snapshot=True,
        resume=True,
    )
    client._remember_outgoing_grants(client.subscribe_body(state="TX"))
    client.seq = 12
    client.boot_id = "boot"
    bodies = client.reconnect_subscribe_bodies()
    assert len(bodies) == 2
    assert bodies[0]["action"] == "subscribe"
    assert bodies[0]["state"] == "NY"
    assert bodies[0]["platform"] == "polymarket_us"
    assert bodies[0]["since_seq"] == 12
    assert bodies[0]["boot_id"] == "boot"
    assert bodies[0]["snapshot"] is True
    assert bodies[1]["action"] == "subscribe"
    assert bodies[1]["state"] == "TX"
    assert "platform" not in bodies[1]
    assert "since_seq" not in bodies[1]
    assert "boot_id" not in bodies[1]
    assert bodies[1]["snapshot"] is True


def test_errors_and_cached_snapshot_and_grant_hello():
    client = MetarClient([], token="YOUR_API_KEY", platform="polymarket_us")
    rec = {"icao": "KNYC", "versions": "v1", "obs_time": "t", "raw_metar": "A"}
    client.handle_frame({"type": "new_metar_arrived", "cached": True, "replay": False, "seq": 80, "data": [rec]})
    assert client.latest["KNYC"]["raw_metar"] == "A"
    assert client.seq is None
    for code in ("invalid_region", "unknown_platform", "too_many_grants"):
        client.handle_frame({"type": "error", "code": code, "message": code})
        assert client.last_error["code"] == code
    # Opening hello with constructor grants queues a resubscribe, and does not
    # wipe the constructor grant lists.
    client.handle_frame({"type": "subscription_updated", "icaos": [], "boot_id": "boot", "seq": 1, "resume": None, "replayed": None})
    assert client._grant_resume_pending is True
    assert client.platforms == ["polymarket_us"]
    client.handle_frame(
        {
            "type": "subscription_updated",
            "icaos": ["KNYC", "KSFO", "KMIA", "KMDW", "KLAX"],
            "platforms": ["polymarket_us"],
            "boot_id": "boot",
            "seq": 1,
            "resume": "full",
            "replayed": 4,
        }
    )
    assert client.held_icaos == ["KNYC", "KSFO", "KMIA", "KMDW", "KLAX"]
    assert client.platforms == ["polymarket_us"]
    assert client.seq is None


# ---- 0.19.0: channels and the single-station REST helpers (server v0.79.0+) -------------------------


def test_channel_name_and_urls():
    assert mobs_ws.channel_name("metar", "KSEA") == "mobs.metar.ksea"
    assert mobs_ws.channel_name("HF", "kord") == "mobs.hf.kord"
    assert mobs_ws.channel_name("datis", "Polymarket-US") == "mobs.datis.polymarket-us"
    with pytest.raises(ValueError):
        mobs_ws.channel_name("radar", "KSEA")
    assert mobs_ws.station_url("wss://mobs.ws/v1/ws/metar", "hf", "kord") == "https://mobs.ws/v1/hf/KORD"
    assert mobs_ws.station_url("ws://127.0.0.1:9/v1/ws/metar", "metar", "KNYC") == "http://127.0.0.1:9/v1/metar/KNYC"
    assert mobs_ws.platforms_url("wss://mobs.ws/v1/ws/metar") == "https://mobs.ws/v1/platforms"
    assert mobs_ws.platforms_url("wss://mobs.ws", "Polymarket") == "https://mobs.ws/v1/platforms/polymarket"
    for code in ("unknown_channel", "not_in_plan", "airport_limit", "unknown_platform"):
        assert code in mobs_ws.ERROR_CODES
    assert mobs_ws.CHANNEL_PLATFORMS == ("kalshi", "polymarket", "polymarket-us")  # kalshi: 0.20.0


def test_channels_are_restored_on_reconnect_in_the_first_body():
    client = MetarClient(["KNYC"], token="t")
    asyncio.run(client.subscribe_channels(["MOBS.HF.KORD", "mobs.metar.polymarket"]))
    assert client.channels == ["mobs.hf.kord", "mobs.metar.polymarket"]
    assert client.has_grants()  # resume rides on the post-connect subscribe, not the handshake
    assert "since_seq" not in client.handshake_url()
    client.seq, client.boot_id = 7, "b1"
    first = client.reconnect_subscribe_bodies()[0]
    assert first["channels"] == ["mobs.hf.kord", "mobs.metar.polymarket"]
    assert first["icaos"] == ["KNYC"] and first["since_seq"] == 7 and first["boot_id"] == "b1"
    asyncio.run(client.unsubscribe_channels(["mobs.hf.kord"]))
    assert client.channels == ["mobs.metar.polymarket"]


def test_subscription_updated_channels_are_held():
    client = MetarClient([], token="t")
    client.handle_frame({"type": "subscription_updated", "icaos": ["KSEA"], "channels": ["mobs.metar.ksea"]})
    assert client.held_channels == ["mobs.metar.ksea"] and client.held_icaos == ["KSEA"]


def _serve_once(status: int, body: dict):
    import http.server
    import json as _json
    import threading

    seen = {}

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_GET(self):  # noqa: N802
            seen["path"] = self.path
            seen["auth"] = self.headers.get("Authorization")
            raw = _json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def log_message(self, *args):
            pass

    server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.handle_request, daemon=True).start()
    return server, seen


def test_fetch_station_returns_the_body_and_raises_plan_errors():
    ok = {"channel": "mobs.hf.kord", "icao": "KORD", "data": None, "attribution": {"official": False}}
    server, seen = _serve_once(200, ok)
    base = f"ws://127.0.0.1:{server.server_port}/v1/ws/metar"
    assert mobs_ws.fetch_station(base, "tok", "hf", "kord") == ok
    assert seen == {"path": "/v1/hf/KORD", "auth": "Bearer tok"}
    server.server_close()
    server, _ = _serve_once(403, {"error": "not_in_plan", "message": "D-ATIS isn't included in this plan"})
    base = f"ws://127.0.0.1:{server.server_port}/v1/ws/metar"
    with pytest.raises(mobs_ws.MobsHTTPError) as exc:
        mobs_ws.fetch_station(base, "tok", "datis", "KLAX")
    assert (exc.value.status, exc.value.code) == (403, "not_in_plan")
    server.server_close()


def test_fetch_platforms_sends_no_key():
    server, seen = _serve_once(200, {"version": 1, "platforms": []})
    base = f"wss://ignored"
    body = mobs_ws.fetch_platforms(f"ws://127.0.0.1:{server.server_port}")
    assert body["version"] == 1 and seen["path"] == "/v1/platforms" and seen["auth"] is None
    server.server_close()


def test_platform_channel_is_not_doubled_as_an_old_platform_grant():
    client = MetarClient([], token="t")
    asyncio.run(client.subscribe_channels(["mobs.metar.polymarket-us"]))
    client.handle_frame({"type": "subscription_updated", "icaos": []})  # first frame opens the session
    client.handle_frame({"type": "subscription_updated", "icaos": ["KNYC"], "channels": ["mobs.metar.polymarket-us"],
                         "platforms": ["polymarket_us", "polymarket_com"]})
    assert client.platforms == ["polymarket_com"]
    bodies = client.reconnect_subscribe_bodies()
    assert bodies[0]["channels"] == ["mobs.metar.polymarket-us"] and bodies[0]["platform"] == "polymarket_com"
