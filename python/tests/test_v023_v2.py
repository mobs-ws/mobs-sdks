"""0.23.0: the /v2/ws client (MobsClient), against local fake servers. Frames follow the server's wire fixtures."""

from __future__ import annotations

import asyncio
import json
import logging
import time

import pytest
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

import mobs_ws
from mobs_ws import (
    MobsClient,
    MobsRefusedError,
    SubscriptionError,
    chunk_rules,
    is_legacy_refusal,
    normalize_products,
    normalize_stations,
    restore_rules,
)
from mobs_ws import v2 as v2mod

TOKEN = "local-test-token"
PRODUCTS = ["metar", "hf", "datis", "cli", "dsm", "forecast", "direct"]

SANDBOX_BODY = {"error": "websocket_not_in_plan", "message": "This key uses the legacy WebSocket at /v1/ws/metar.",
                "plan": "sandbox", "legacy_ws": "/v1/ws/metar"}
TRIAL_BODY = {"error": "websocket_not_in_plan",
              "message": "Trial uses the snapshot files. Poll GET /v1/snapshots/observations.json or GET "
                         "/v1/snapshots/forecasts.json with your API key, or upgrade to Core for the WebSocket.",
              "plan": "trial", "snapshots": ["/v1/snapshots/observations.json", "/v1/snapshots/forecasts.json"],
              "history": "/v1/history", "upgrade_url": "https://mobs.ws/pricing"}
PLAN_REQUIRED_BODY = {"error": "plan_required", "message": "Start Trial, Core or Core+ at /pricing.", "plan": "none",
                      "upgrade_url": "https://mobs.ws/pricing"}


def hello(boot: str = "b1", seq: int = 100, plan: str = "core_plus", scope: str = "all") -> dict:
    return {"type": "hello", "protocol": 2, "boot_id": boot, "seq": seq, "server_time": "2026-12-21T18:00:00.123+00:00",
            "plan": plan, "station_scope": scope,
            "limits": {"connections": 3, "message_bytes": 65536, "messages_per_min": 600, "rules_per_message": 32},
            "products": list(PRODUCTS)}


def metar(icao: str = "KNYC", minute: int = 51, hour: int = 18, **kw) -> dict:
    when = f"2026-12-21T{hour:02d}:{minute:02d}:00+00:00"
    out = {"icao": icao, "raw_metar": f"METAR {icao} 21{hour:02d}{minute:02d}Z 31010KT 10SM FEW250 04/M04 A3022",
           "obs_time": when, "report_type": "METAR", "versions": f"{when}/METAR/0", "awc_confirmed": False,
           "awc_confirmed_at": None, "revision": 0, "cor": False}
    out.update(kw)
    return out


def event(product: str, station: str, seq: int, data: dict, **kw) -> dict:
    return {"type": "event", "product": product, "station": station, "seq": seq, "data": data, **kw}


def subscribed(op_id, *, boot: str = "b1", seq: int = 100, active: dict | None = None, replay=None,
               snapshot: bool = False, **kw) -> dict:
    return {"type": "subscribed", "id": op_id, "boot_id": boot, "seq": seq, "added": [], "active": active or {},
            "replay": replay, "snapshot": snapshot, **kw}


async def send(ws, frame: dict) -> None:
    await ws.send(json.dumps(frame))


async def recv(ws, timeout: float = 5.0) -> dict:
    return json.loads(await asyncio.wait_for(ws.recv(), timeout))


async def until(check, timeout: float = 8.0) -> None:
    deadline = time.monotonic() + timeout
    while not check():
        if time.monotonic() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.01)


def url(port: int) -> str:
    return f"ws://127.0.0.1:{port}/v2/ws"


async def _http_server(answers: list[tuple[int, dict, object]]):
    """A raw HTTP server that refuses each handshake with the next answer (the last one repeats)."""
    hits: list[float] = []

    async def handler(reader, writer):
        try:
            await asyncio.wait_for(reader.read(4096), timeout=1)
        except Exception:
            pass
        status, headers, body = answers[min(len(hits), len(answers) - 1)]
        hits.append(time.monotonic())
        payload = body.encode() if isinstance(body, str) else json.dumps(body).encode()
        kind = "text/plain" if isinstance(body, str) else "application/json"
        head = "".join(f"{k}: {v}\r\n" for k, v in headers.items())
        writer.write(f"HTTP/1.1 {status} x\r\nContent-Type: {kind}\r\n{head}Content-Length: {len(payload)}"
                     f"\r\nConnection: close\r\n\r\n".encode() + payload)
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(handler, "127.0.0.1", 0)
    return server, server.sockets[0].getsockname()[1], hits


# ---- request shapes -------------------------------------------------------------------------------------------


def test_station_and_product_shapes():
    assert normalize_stations("US") == "us" and normalize_stations("all") == "all"
    assert normalize_stations("knyc, klga,KNYC") == ["KNYC", "KLGA"]
    assert normalize_stations(["kord"]) == ["KORD"]
    assert normalize_products("all") == "all" and normalize_products("metar,HF") == ["metar", "hf"]
    assert normalize_products(["a_future_product"]) == ["a_future_product"]  # new server products pass through
    for bad in ("", "K", ["KNYC,KLGA"], ["K LAX"], 5, {"stations": "us"}, "us,KNYC"):
        with pytest.raises(ValueError):
            normalize_stations(bad)
    for bad in ("", [], ["metar!"], 3):
        with pytest.raises(ValueError):
            normalize_products(bad)


def test_large_requests_are_split_into_messages_the_server_accepts():
    codes = [f"K{i:03d}" for i in range(450)]
    chunks = chunk_rules([{"stations": codes, "products": ["metar"]}])
    assert [len(c) for c in chunks] == [1, 1, 1]
    assert [len(c[0]["stations"]) for c in chunks] == [200, 200, 50]
    many = [{"stations": "us", "products": [p]} for p in ["metar"] * 40]
    assert [len(c) for c in chunk_rules(many)] == [32, 8]
    client = MobsClient(token=TOKEN, url=url(1))
    ops = client._build_ops("subscribe", codes, "metar", None, snapshot=True, op_id="mine")
    assert [len(op.body["stations"]) for op in ops] == [200, 200, 50]
    assert [op.id for op in ops] == ["mine", "sdk-1", "sdk-2"] and all(op.body["snapshot"] is True for op in ops)
    with pytest.raises(ValueError):
        client._build_ops("subscribe", "us", None, None, snapshot=None, op_id=None)
    with pytest.raises(ValueError):
        client._build_ops("subscribe", "us", "metar", None, snapshot=None, op_id="x" * 65)


def test_restore_rules_rebuild_the_servers_active_view():
    active = {
        "metar": {"stations": "us", "count": 30, "excluded": ["KJFK"], "extra": ["CYYZ"]},
        "hf": {"stations": ["KORD", "KNYC"], "count": 2},
        "cli": {"stations": ["KORD", "KNYC"], "count": 2},
        "dsm": {"stations": "all", "count": 900},
        "datis": {"stations": [], "count": 0},
        "a_future_product": {"stations": ["KSEA"], "count": 1},
        "broken": "not a view",
    }
    rules, exclusions = restore_rules(active)
    assert rules == [
        {"stations": "us", "products": ["metar"]},
        {"stations": "all", "products": ["dsm"]},
        {"stations": ["CYYZ"], "products": ["metar"]},
        {"stations": ["KORD", "KNYC"], "products": ["hf", "cli"]},
        {"stations": ["KSEA"], "products": ["a_future_product"]},
    ]
    assert exclusions == [{"stations": ["KJFK"], "products": ["metar"]}]
    assert restore_rules({}) == ([], []) and restore_rules(None) == ([], [])


def test_the_client_refuses_a_v1_url_and_needs_a_key(monkeypatch):
    with pytest.raises(ValueError):
        MobsClient(token=TOKEN, url="wss://mobs.ws/v1/ws/metar")
    with pytest.raises(ValueError):
        MobsClient(token=TOKEN, url="https://mobs.ws/v2/ws")
    monkeypatch.delenv("MOBS_TOKEN", raising=False)
    with pytest.raises(ValueError):
        MobsClient()
    monkeypatch.setenv("MOBS_TOKEN", TOKEN)
    client = MobsClient(url="wss://mobs.ws/v2/ws?token=" + TOKEN)
    assert TOKEN not in repr(client)
    assert mobs_ws.DEFAULT_V2_URL == "wss://mobs.ws/v2/ws" and MobsClient.__init__.__kwdefaults__["url"] == "wss://mobs.ws/v2/ws"


# ---- one socket: hello, subscribe, snapshots, events ---------------------------------------------------------


def test_hello_subscribe_snapshot_and_events_over_a_socket():
    received: list[dict] = []
    headers: list = []
    seen: dict[str, list] = {"frame": [], "hello": [], "subscribed": [], "event": [], "snapshot": [], "end": [], "notice": []}

    async def handler(ws):
        headers.append(ws.request.headers)
        await send(ws, hello())
        body = await recv(ws)
        received.append(body)
        await send(ws, subscribed(body["id"], seq=101, snapshot=True, coverage={"metar": {"KXYZ": False}},
                                  active={"metar": {"stations": ["KNYC"], "count": 1}}, a_future_key=1))
        await send(ws, {"type": "snapshot", "id": body["id"], "product": "metar", "station": "KNYC", "seq": 99999,
                        "data": metar(minute=51, hour=17, awc_confirmed=True)})
        await send(ws, {"type": "snapshot_end", "id": body["id"], "count": 1, "reason": "requested"})
        await send(ws, {"type": "a_frame_type_from_later", "seq": 123456})
        await send(ws, {"type": "notice", "code": "feed", "notices": [{"code": "x", "message": "m"}]})
        await send(ws, event("metar", "KNYC", 105, metar(minute=51), another_new_key=True))
        await send(ws, {"type": "notice", "code": "awc_confirmed", "station": "KNYC",
                        "versions": metar(minute=51)["versions"], "awc_confirmed_at": "2026-12-21T18:54:12.300+00:00",
                        "seq": 106})
        await ws.wait_closed()

    async def snap(frame):  # an async callback
        await asyncio.sleep(0)
        seen["snapshot"].append(frame)

    def end(frame):
        seen["end"].append(frame)
        raise RuntimeError("a callback bug")  # contained: the socket keeps going

    async def go():
        async with serve(handler, "127.0.0.1", 0) as server:
            client = MobsClient(["knyc"], "metar", token=TOKEN, url=url(server.sockets[0].getsockname()[1]),
                                on_frame=seen["frame"].append, on_hello=seen["hello"].append,
                                on_subscribed=seen["subscribed"].append, on_event=seen["event"].append,
                                on_snapshot=snap, on_snapshot_end=end, on_notice=seen["notice"].append)
            task = asyncio.create_task(client.run_forever())
            await until(lambda: len(seen["notice"]) >= 2)
            assert client.connected
            client.stop()
            await asyncio.wait_for(task, 5)
            return client

    client = asyncio.run(go())
    assert headers[0]["Authorization"] == f"Bearer {TOKEN}"
    assert headers[0]["User-Agent"].startswith("mobs-ws/0.23.0")
    assert received == [{"op": "subscribe", "stations": ["KNYC"], "products": ["metar"], "snapshot": True, "id": "sdk-1"}]
    assert len(seen["hello"]) == 1 and client.plan == "core_plus" and client.station_scope == "all"
    assert client.limits["rules_per_message"] == 32 and client.products == PRODUCTS and client.boot_id == "b1"
    assert len(seen["subscribed"]) == 1 and client.active == {"metar": {"stations": ["KNYC"], "count": 1}}
    assert len(seen["snapshot"]) == 1 and len(seen["end"]) == 1 and client.callback_errors == 1
    assert [f["seq"] for f in seen["event"]] == [105]
    assert any(f["type"] == "a_frame_type_from_later" for f in seen["frame"])  # ignored, but visible on on_frame
    assert client.cursor == ("b1", 105)  # never the snapshot's seq
    held = client.latest["metar"]["KNYC"]
    assert held["obs_time"] == "2026-12-21T18:51:00+00:00" and held["awc_confirmed"] is True
    assert client.feed == [{"code": "x", "message": "m"}]
    assert not client.connected and client.last_replay is None


# ---- reconnect: restore, resume, exclusions, duplicates -------------------------------------------------------


def test_reconnect_restores_the_active_view_and_resumes_from_the_highest_event_seq():
    sessions: list[list[dict]] = []
    gate_held: list[bool] = []
    active = {"metar": {"stations": "us", "count": 3, "excluded": ["KJFK"], "extra": ["CYYZ"]},
              "hf": {"stations": ["KORD"], "count": 1}}

    async def handler(ws):
        mine: list[dict] = []
        sessions.append(mine)
        if len(sessions) == 1:
            await send(ws, hello("b1", 100))
            body = await recv(ws)
            mine.append(body)
            await send(ws, subscribed(body["id"], active=active))
            for seq, icao in ((101, "KNYC"), (102, "KLGA"), (103, "KNYC")):
                await send(ws, event("metar", icao, seq, metar(icao, minute=seq - 50)))
            await send(ws, {"type": "notice", "code": "server_restarting", "remaining_seconds": 0, "message": "bye"})
            await ws.close(1001, "server restarting")
            return
        await send(ws, hello("b1", 110))
        first = await recv(ws)
        mine.append(first)
        try:
            mine.append(await recv(ws, timeout=0.3))
            gate_held.append(False)
        except asyncio.TimeoutError:
            gate_held.append(True)  # nothing else is sent before the resume subscribe is answered
        await send(ws, subscribed(first["id"], seq=110, active=active,
                                  replay={"state": "full", "reason": None, "replayed": 2}))
        await send(ws, event("metar", "KNYC", 103, metar("KNYC", minute=53), replay=True))  # a repeat: skipped
        await send(ws, event("metar", "KLGA", 104, metar("KLGA", minute=54), replay=True))
        await send(ws, event("metar", "KJFK", 105, metar("KJFK", minute=55)))  # excluded until the unsubscribe lands
        second = await recv(ws)
        mine.append(second)
        await send(ws, {"type": "unsubscribed", "id": second["id"], "removed": second["rules"], "active": active})
        await send(ws, event("metar", "KBOS", 107, metar("KBOS", minute=57)))
        await ws.wait_closed()

    events: list[dict] = []

    async def go():
        async with serve(handler, "127.0.0.1", 0) as server:
            client = MobsClient("us", "metar", token=TOKEN, url=url(server.sockets[0].getsockname()[1]),
                                snapshot=False, on_event=events.append)
            client._backoff = 0.02
            task = asyncio.create_task(client.run_forever())
            await until(lambda: any(e["seq"] == 107 for e in events))
            client.stop()
            await asyncio.wait_for(task, 5)
            return client

    client = asyncio.run(go())
    assert sessions[0][0] == {"op": "subscribe", "stations": "us", "products": ["metar"], "snapshot": False, "id": "sdk-1"}
    first, second = sessions[1]
    assert first == {"op": "subscribe", "id": "sdk-2", "snapshot": False, "since_seq": 103, "boot_id": "b1",
                     "rules": [{"stations": "us", "products": ["metar"]}, {"stations": ["CYYZ"], "products": ["metar"]},
                               {"stations": ["KORD"], "products": ["hf"]}]}
    assert gate_held == [True]
    assert second == {"op": "unsubscribe", "id": "sdk-3", "rules": [{"stations": ["KJFK"], "products": ["metar"]}]}
    assert [e["seq"] for e in events] == [101, 102, 103, 104, 107]
    assert client.duplicates_skipped == 1 and client.cursor == ("b1", 107)
    assert client.last_replay == {"state": "full", "reason": None, "replayed": 2} and client.restore_dropped == []


def test_a_resume_that_falls_back_takes_the_new_boot_after_the_fallback_snapshots():
    sessions: list[list[dict]] = []

    async def handler(ws):
        mine: list[dict] = []
        sessions.append(mine)
        n = len(sessions)
        if n == 1:
            await send(ws, hello("b1", 100))
            body = await recv(ws)
            mine.append(body)
            await send(ws, subscribed(body["id"], active={"metar": {"stations": ["KNYC"], "count": 1}}))
            await send(ws, event("metar", "KNYC", 105, metar(minute=5)))
            await send(ws, event("metar", "KNYC", 110, metar(minute=10)))
            await ws.close(1011, "keepalive ping timeout")
        elif n == 2:
            await send(ws, hello("b2", 5))
            body = await recv(ws)
            mine.append(body)
            await send(ws, subscribed(body["id"], boot="b2", seq=6, active={"metar": {"stations": ["KNYC"], "count": 1}},
                                      replay={"state": "none", "reason": "boot_id_mismatch", "replayed": 0}))
            await send(ws, {"type": "notice", "code": "replay_truncated", "state": "none", "reason": "boot_id_mismatch",
                            "fallback": "/v1/metar/latest"})
            await send(ws, {"type": "snapshot", "id": body["id"], "product": "metar", "station": "KNYC", "seq": 3,
                            "data": metar(minute=15)})
            await send(ws, {"type": "snapshot_end", "id": body["id"], "count": 1, "reason": "replay_fallback"})
            await send(ws, event("metar", "KNYC", 7, metar(minute=20)))
            await ws.close(1000)
        else:
            await send(ws, hello("b2", 9))
            mine.append(await recv(ws))
            await ws.wait_closed()

    async def go():
        async with serve(handler, "127.0.0.1", 0) as server:
            client = MobsClient(["KNYC"], ["metar"], token=TOKEN, url=url(server.sockets[0].getsockname()[1]),
                                snapshot=False)
            client._backoff = 0.02
            task = asyncio.create_task(client.run_forever())
            await until(lambda: len(sessions) == 3 and sessions[2])
            client.stop()
            await asyncio.wait_for(task, 5)
            return client

    client = asyncio.run(go())
    assert sessions[1][0]["since_seq"] == 110 and sessions[1][0]["boot_id"] == "b1"
    assert sessions[2][0]["since_seq"] == 7 and sessions[2][0]["boot_id"] == "b2"
    assert client.replay_truncated["reason"] == "boot_id_mismatch"
    assert client.last_replay["state"] == "none"
    assert client.latest["metar"]["KNYC"]["obs_time"] == "2026-12-21T18:20:00+00:00"


def test_a_refused_restore_rule_is_trimmed_and_sent_again_with_the_cursor():
    sessions: list[list[dict]] = []

    async def handler(ws):
        mine: list[dict] = []
        sessions.append(mine)
        if len(sessions) == 1:
            await send(ws, hello("b1", 100))
            body = await recv(ws)
            mine.append(body)
            await send(ws, subscribed(body["id"], active={"metar": {"stations": "all", "count": 9}}))
            await send(ws, event("metar", "KNYC", 101, metar()))
            await ws.close(1001)
            return
        await send(ws, hello("b1", 120, plan="core", scope="us"))  # the plan went down to Core while away
        first = await recv(ws)
        mine.append(first)
        await send(ws, {"type": "error", "id": first["id"], "code": "not_in_plan", "rule": 0, "stations": "all",
                        "plan": "core", "station_scope": "us", "message": "Core's WebSocket covers US stations only."})
        second = await recv(ws)
        mine.append(second)
        await send(ws, subscribed(second["id"], seq=120, active={"metar": {"stations": "us", "count": 3}},
                                  replay={"state": "full", "reason": None, "replayed": 0}))
        await ws.wait_closed()

    async def go():
        async with serve(handler, "127.0.0.1", 0) as server:
            client = MobsClient("all", "metar", token=TOKEN, url=url(server.sockets[0].getsockname()[1]), snapshot=False)
            client._backoff = 0.02
            task = asyncio.create_task(client.run_forever())
            await until(lambda: client.active == {"metar": {"stations": "us", "count": 3}})
            client.stop()
            await asyncio.wait_for(task, 5)
            return client

    client = asyncio.run(go())
    first, second = sessions[1]
    assert first["rules"] == [{"stations": "all", "products": ["metar"]}] and first["since_seq"] == 101
    assert second["rules"] == [{"stations": "us", "products": ["metar"]}] and second["since_seq"] == 101
    assert second["boot_id"] == "b1" and second["id"] != first["id"]
    assert client.restore_dropped[0]["replaced_by"] == "us" and client.last_error["code"] == "not_in_plan"


def test_an_unanswered_request_is_sent_again_after_the_restore():
    sessions: list[list[dict]] = []

    async def handler(ws):
        mine: list[dict] = []
        sessions.append(mine)
        if len(sessions) == 1:
            await send(ws, hello("b1", 100))
            body = await recv(ws)
            mine.append(body)
            await send(ws, subscribed(body["id"], active={"metar": {"stations": ["KNYC"], "count": 1}}))
            mine.append(await recv(ws))  # the user's KLGA subscribe: never answered on this socket
            await ws.close(1001)
            return
        await send(ws, hello("b1", 100))
        first = await recv(ws)
        mine.append(first)
        await send(ws, subscribed(first["id"], active={"metar": {"stations": ["KNYC"], "count": 1}},
                                  replay={"state": "full", "reason": None, "replayed": 0}))
        again = await recv(ws)
        mine.append(again)
        await send(ws, subscribed(again["id"], active={"metar": {"stations": ["KLGA", "KNYC"], "count": 2}}))
        await ws.wait_closed()

    async def go():
        async with serve(handler, "127.0.0.1", 0) as server:
            acks: list[dict] = []
            client = MobsClient(["KNYC"], ["metar"], token=TOKEN, url=url(server.sockets[0].getsockname()[1]),
                                snapshot=False, on_subscribed=acks.append)
            client._backoff = 0.02
            task = asyncio.create_task(client.run_forever())
            await until(lambda: len(acks) == 1)
            waiter = asyncio.create_task(client.subscribe(["KLGA"], ["metar"], wait=True, timeout=8))
            frame = await waiter
            client.stop()
            await asyncio.wait_for(task, 5)
            return client, frame

    client, frame = asyncio.run(go())
    assert sessions[0][1] == {"op": "subscribe", "stations": ["KLGA"], "products": ["metar"], "id": "sdk-2"}
    restore, again = sessions[1]
    assert restore["rules"] == [{"stations": ["KNYC"], "products": ["metar"]}] and restore["since_seq"] == 100
    assert again == sessions[0][1]  # the same request, after the restore
    assert frame["id"] == "sdk-2" and client.active["metar"]["count"] == 2


# ---- requests and answers -------------------------------------------------------------------------------------


def test_subscribe_unsubscribe_and_ping_wait_for_their_answers():
    received: list[dict] = []

    async def handler(ws):
        await send(ws, hello(plan="core", scope="us"))
        async for text in ws:
            body = json.loads(text)
            received.append(body)
            if body["op"] == "ping":
                await send(ws, {"type": "pong", "id": body["id"]})
            elif body["op"] == "subscribe" and body.get("stations") == ["CYYZ"]:
                await send(ws, {"type": "error", "id": body["id"], "code": "not_in_plan", "rule": 0,
                                "stations": ["CYYZ"], "plan": "core", "station_scope": "us",
                                "message": "Core's WebSocket covers US stations only."})
            elif body["op"] == "subscribe":
                await send(ws, subscribed(body["id"], active={"metar": {"stations": "us", "count": 29}}))
            else:
                await send(ws, {"type": "unsubscribed", "id": body["id"],
                                "removed": [{"stations": "all", "products": "all"}], "active": {}})

    async def go():
        async with serve(handler, "127.0.0.1", 0) as server:
            client = MobsClient(token=TOKEN, url=url(server.sockets[0].getsockname()[1]))
            task = asyncio.create_task(client.run_forever())
            ack = await client.subscribe("us", ["metar"], id="mine", wait=True, timeout=5)
            with pytest.raises(SubscriptionError) as refused:
                await client.subscribe(["CYYZ"], "metar", wait=True, timeout=5)
            rtt = await client.ping()
            gone = await client.unsubscribe(all=True, wait=True, timeout=5)
            client.stop()
            await asyncio.wait_for(task, 5)
            return client, ack, refused.value, rtt, gone

    client, ack, refused, rtt, gone = asyncio.run(go())
    assert received[0] == {"op": "subscribe", "stations": "us", "products": ["metar"], "id": "mine"}
    assert ack["id"] == "mine" and ack["active"]["metar"]["count"] == 29
    assert refused.code == "not_in_plan" and refused.stations == ["CYYZ"] and refused.rule == 0
    assert rtt >= 0 and received[2]["op"] == "ping"
    assert received[3] == {"op": "unsubscribe", "all": True, "id": "sdk-2"}
    assert gone["active"] == {} and client.active == {} and client.plan == "core"
    with pytest.raises(ValueError):
        asyncio.run(client.unsubscribe("us", "metar", all=True))


def test_a_missing_pong_closes_the_socket_and_reconnects():
    sessions: list[list[dict]] = []

    async def handler(ws):
        mine: list[dict] = []
        sessions.append(mine)
        await send(ws, hello())
        async for text in ws:
            body = json.loads(text)
            mine.append(body)
            if body["op"] == "subscribe":
                await send(ws, subscribed(body["id"], active={"metar": {"stations": "us", "count": 1}}))
            elif body["op"] == "ping" and len(sessions) > 1:
                await send(ws, {"type": "pong", "id": body["id"]})  # only the second socket answers

    closes: list[dict] = []

    async def go():
        async with serve(handler, "127.0.0.1", 0) as server:
            client = MobsClient("us", "metar", token=TOKEN, url=url(server.sockets[0].getsockname()[1]), snapshot=False,
                                heartbeat_s=0.1, heartbeat_timeout_s=0.15, on_close=closes.append)
            client._backoff = 0.02
            task = asyncio.create_task(client.run_forever())
            await until(lambda: len(sessions) == 2 and sum(b["op"] == "ping" for b in sessions[1]) >= 3)
            client.stop()
            await asyncio.wait_for(task, 5)
            return client

    client = asyncio.run(go())
    assert {"op": "ping", "id": "hb-1"} in sessions[0]
    assert client.heartbeat_failures == 1 and len(sessions) == 2
    assert closes[0]["code"] == 1001  # the client closed the silent socket itself, then reconnected


def _heartbeats_running() -> list:
    return [t for t in asyncio.all_tasks() if not t.done() and getattr(t.get_coro(), "__name__", "") == "_heartbeat"]


def test_a_pong_behind_a_long_snapshot_batch_keeps_the_socket():
    # The server answers one message at a time and finishes the whole subscribe (here: snapshots for longer than
    # 2 x heartbeat_timeout_s) before it reads the heartbeat ping. Frames keep arriving, so the socket stays open.
    timeout, batch_s, heartbeat_s = 0.3, 1.0, 0.05
    sessions: list[int] = []
    sent: list[str] = []
    marks: dict[str, float] = {}
    pinged: list[str] = []

    async def handler(ws):
        sessions.append(1)
        await send(ws, hello("b1", 100))
        body = await recv(ws)
        await send(ws, subscribed(body["id"], snapshot=True, active={"metar": {"stations": "us", "count": 1}}))
        started = time.monotonic()
        while time.monotonic() - started < batch_s:
            icao = f"K{len(sent):03d}"
            sent.append(icao)
            await send(ws, {"type": "snapshot", "id": body["id"], "product": "metar", "station": icao,
                            "seq": 10 + len(sent), "data": metar(icao)})
            await asyncio.sleep(0.02)
        marks["batch"] = time.monotonic() - started
        await send(ws, {"type": "snapshot_end", "id": body["id"], "count": len(sent), "reason": "requested"})
        ping = await recv(ws)  # read only now: the heartbeat ping waited behind the whole subscribe
        pinged.append(ping["id"])
        await send(ws, {"type": "pong", "id": ping["id"]})
        await send(ws, event("metar", "KNYC", 101, metar()))
        async for text in ws:
            body = json.loads(text)
            if body["op"] == "ping":
                await send(ws, {"type": "pong", "id": body["id"]})

    snapshots: list[dict] = []
    events: list[dict] = []

    def frame_seen(frame: dict) -> None:
        if frame["type"] == "pong":
            marks.setdefault("pong", time.monotonic())

    async def go():
        async with serve(handler, "127.0.0.1", 0) as server:
            client = MobsClient("us", "metar", token=TOKEN, url=url(server.sockets[0].getsockname()[1]),
                                heartbeat_s=heartbeat_s, heartbeat_timeout_s=timeout, on_snapshot=snapshots.append,
                                on_event=events.append, on_frame=frame_seen,
                                on_hello=lambda frame: marks.setdefault("hello", time.monotonic()))
            client._backoff = 0.02
            task = asyncio.create_task(client.run_forever())
            await until(lambda: events)
            client.stop()
            await asyncio.wait_for(task, 5)
            assert not _heartbeats_running() and client._pongs == {}  # nothing left behind
            return client

    client = asyncio.run(go())
    assert marks["batch"] > heartbeat_s + 2 * timeout  # longer than the old limit (two heartbeat_timeout_s windows)
    assert marks["pong"] - marks["hello"] > heartbeat_s + 2 * timeout  # the pong came after the whole batch
    assert pinged == ["hb-1"] and len(sessions) == 1 and client.heartbeat_failures == 0
    assert len(snapshots) == len(sent) and client.cursor == ("b1", 101)  # the subscribe completed, then live events


async def _black_hole_proxy(target_port: int):
    """A loopback TCP proxy. Adding a connection's index to ``frozen`` turns it half-open: nothing more is forwarded
    either way and nothing is closed."""
    frozen: set[int] = set()
    writers: list[asyncio.StreamWriter] = []
    opened = [0]

    async def pipe(index: int, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while True:
                data = await reader.read(65536)
                if not data:
                    break
                if index not in frozen:
                    writer.write(data)
                    await writer.drain()
        except (ConnectionError, OSError):
            pass
        finally:
            if index not in frozen:
                writer.close()

    async def handle(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        index = opened[0]
        opened[0] += 1
        up_reader, up_writer = await asyncio.open_connection("127.0.0.1", target_port)
        writers.extend([writer, up_writer])
        await asyncio.gather(pipe(index, reader, up_writer), pipe(index, up_reader, writer))

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    return server, server.sockets[0].getsockname()[1], frozen, writers


def test_a_half_open_socket_is_closed_by_the_heartbeat_and_the_client_resumes(monkeypatch):
    monkeypatch.setattr(v2mod, "CLOSE_TIMEOUT_S", 0.2)  # the close handshake never completes through the black hole
    sessions: list[list[dict]] = []

    async def handler(ws):
        mine: list[dict] = []
        sessions.append(mine)
        await send(ws, hello("b1", 100))
        try:
            async for text in ws:
                body = json.loads(text)
                mine.append(body)
                if body["op"] == "subscribe":
                    await send(ws, subscribed(body["id"], active={"metar": {"stations": "us", "count": 1}}))
                    if len(sessions) == 1:
                        await send(ws, event("metar", "KNYC", 101, metar()))
                elif body["op"] == "ping":
                    await send(ws, {"type": "pong", "id": body["id"]})
        except ConnectionClosed:  # the frozen connection, torn down at the end of the test
            pass

    events: list[dict] = []
    closes: list[dict] = []

    async def go():
        async with serve(handler, "127.0.0.1", 0) as server:
            proxy, port, frozen, writers = await _black_hole_proxy(server.sockets[0].getsockname()[1])
            try:
                client = MobsClient("us", "metar", token=TOKEN, url=url(port), snapshot=False, heartbeat_s=0.1,
                                    heartbeat_timeout_s=0.2, on_event=events.append, on_close=closes.append)
                client._backoff = 0.02
                task = asyncio.create_task(client.run_forever())
                await until(lambda: events and any(b["op"] == "ping" for b in sessions[0]))
                frozen.add(0)  # the first connection goes half-open: no frames, no close, no error
                await until(lambda: len(sessions) == 2 and sum(b["op"] == "ping" for b in sessions[1]) >= 2)
                client.stop()
                await asyncio.wait_for(task, 5)
                assert not _heartbeats_running() and client._pongs == {}
                return client
            finally:
                for writer in writers:
                    writer.transport.abort()
                proxy.close()

    client = asyncio.run(go())
    assert client.heartbeat_failures == 1 and closes[0]["code"] in (1001, 1006)
    assert sessions[1][0]["op"] == "subscribe" and sessions[1][0]["since_seq"] == 101  # reconnected and resumed
    assert [e["seq"] for e in events] == [101]


def test_an_error_frame_with_the_heartbeat_id_counts_as_an_answer():
    sessions: list[int] = []
    pings: list[str] = []

    async def handler(ws):
        sessions.append(1)
        await send(ws, hello())
        async for text in ws:
            body = json.loads(text)
            if body["op"] == "subscribe":
                await send(ws, subscribed(body["id"], active={"metar": {"stations": "us", "count": 1}}))
            elif body["op"] == "ping":  # a server that answers the ping with an error frame, never a pong
                pings.append(body["id"])
                await send(ws, {"type": "error", "id": body["id"], "code": "bad_request", "message": "no pings here"})

    errors: list[dict] = []

    async def go():
        async with serve(handler, "127.0.0.1", 0) as server:
            client = MobsClient("us", "metar", token=TOKEN, url=url(server.sockets[0].getsockname()[1]), snapshot=False,
                                heartbeat_s=0.05, heartbeat_timeout_s=0.15, on_error=errors.append)
            client._backoff = 0.02
            task = asyncio.create_task(client.run_forever())
            await until(lambda: len(pings) >= 8)  # well past 2 x heartbeat_timeout_s after the first ping
            client.stop()
            await asyncio.wait_for(task, 5)
            assert not _heartbeats_running() and client._pongs == {}
            return client

    client = asyncio.run(go())
    assert len(sessions) == 1 and client.heartbeat_failures == 0
    assert pings[:3] == ["hb-1", "hb-2", "hb-3"] and errors[0]["id"] == "hb-1"  # still reported as an error frame
    assert client.last_error["code"] == "bad_request"


# ---- refusals and close codes ----------------------------------------------------------------------------------


@pytest.mark.parametrize("status,body", [
    (401, {"error": "unauthorized", "message": "missing or unknown API key"}),
    (403, SANDBOX_BODY),
    (403, TRIAL_BODY),
    (403, PLAN_REQUIRED_BODY),
    (403, {"error": "access_expired", "message": "Your access ended."}),
    (403, {"error": "access_pending", "message": "Your payment is being confirmed."}),
    (403, {"error": "key_limit", "message": "This key is over its limit."}),
    (403, {"error": "forbidden", "message": "This key cannot use the stream."}),
    (410, {"error": "gone", "message": "This endpoint is retired."}),
    (422, {"error": "bad_request", "message": "unknown query parameter"}),
    (404, "404 Not Found"),
])
def test_permanent_refusals_stop_after_one_attempt(status, body):
    async def go():
        server, port, hits = await _http_server([(status, {}, body)])
        client = MobsClient("us", "metar", token=TOKEN, url=url(port))
        try:
            with pytest.raises(MobsRefusedError) as info:
                await asyncio.wait_for(client.run_forever(), 5)
        finally:
            server.close()
        return client, info.value, hits

    client, error, hits = asyncio.run(go())
    assert len(hits) == 1 and error.status == status and client.last_refusal["status"] == status
    if body is SANDBOX_BODY:  # the library names the v1 client itself, then quotes the server
        assert error.code == body["error"] and error.message == str(error)
        assert "MetarClient" in str(error) and "--v1" in str(error) and body["message"] in str(error)
        assert error.body["message"] == body["message"]  # the server's text, as sent
    elif isinstance(body, dict):
        assert error.code == body["error"] and error.message == body["message"]
        assert "MetarClient" not in str(error) and "--v1" not in str(error)  # Trial, plan_required ...: no v1 advice
    else:
        assert error.code == "http_404" and "MetarClient" in error.message
    if body is SANDBOX_BODY:
        assert error.is_legacy_key and error.legacy_ws == "/v1/ws/metar" and error.plan == "sandbox"
        assert client.legacy_ws == "/v1/ws/metar" and is_legacy_refusal(client.last_refusal)
    else:
        assert not error.is_legacy_key and client.legacy_ws is None
    if body is TRIAL_BODY:
        assert error.plan == "trial" and error.upgrade_url == "https://mobs.ws/pricing"


def test_429_waits_for_retry_after_then_a_401_stops():
    async def go():
        server, port, hits = await _http_server([
            (429, {"Retry-After": "1"}, {"error": "rate_limited", "message": "too many connections for this account",
                                         "retry_after_s": 1}),
            (401, {}, {"error": "unauthorized", "message": "missing or unknown API key"}),
        ])
        client = MobsClient("us", "metar", token=TOKEN, url=url(port))
        client._backoff = 0.01
        try:
            with pytest.raises(MobsRefusedError):
                await asyncio.wait_for(client.run_forever(), 8)
        finally:
            server.close()
        return hits

    hits = asyncio.run(go())
    assert len(hits) == 2 and hits[1] - hits[0] >= 1.0


def test_4403_after_a_plan_error_frame_stops(caplog):
    sessions: list[int] = []

    async def handler(ws):
        sessions.append(1)
        await send(ws, hello())
        await recv(ws)
        await send(ws, {"type": "error", "code": "websocket_not_in_plan", "plan": "trial",
                        "message": "Trial uses the snapshot files.", "upgrade_url": "https://mobs.ws/pricing"})
        await ws.close(4403, "plan does not include the WebSocket")

    async def go():
        async with serve(handler, "127.0.0.1", 0) as server:
            client = MobsClient("us", "metar", token=TOKEN, url=url(server.sockets[0].getsockname()[1]))
            with pytest.raises(MobsRefusedError) as info:
                await asyncio.wait_for(client.run_forever(), 5)
            return info.value

    caplog.set_level(logging.DEBUG, logger="mobs_ws")  # the client's loggers, including mobs_ws.wire (websockets)
    error = asyncio.run(go())
    assert len(sessions) == 1 and error.close_code == 4403 and error.code == "websocket_not_in_plan"
    assert error.plan == "trial" and error.upgrade_url == "https://mobs.ws/pricing" and not error.is_legacy_key
    assert error.message == "Trial uses the snapshot files."
    assert "MetarClient" not in str(error) and "--v1" not in str(error)  # Trial is never pointed at the v1 client
    assert TOKEN not in caplog.text  # DEBUG logs (including the websockets handshake lines) never show the key
    assert "Authorization" not in caplog.text or "Bearer [redacted]" in caplog.text


UNAUTHORIZED = [(401, {}, {"error": "unauthorized", "message": "API key not recognized."})]


def _wire_text(caplog) -> str:
    return "\n".join(f"{r.name} {r.getMessage()}" for r in caplog.records)


@pytest.mark.parametrize("query", ["", f"?token={TOKEN}"])
def test_the_legacy_client_never_logs_the_key_at_debug(caplog, query):
    # MetarClient (mobs-ws --v1) uses the same redacting logger as MobsClient: every logger is captured at DEBUG,
    # so the websockets library's default "websockets.client" logger would show up here too.
    async def go():
        server, port, hits = await _http_server(UNAUTHORIZED)
        try:
            client = mobs_ws.MetarClient(["KNYC"], token=TOKEN, url=f"ws://127.0.0.1:{port}/v1/ws/metar{query}")
            await asyncio.wait_for(client.run_forever(), 5)  # 401: stops without a retry
        finally:
            server.close()
        return client, hits

    caplog.set_level(logging.DEBUG)
    client, hits = asyncio.run(go())
    assert len(hits) == 1 and client.last_refusal["status"] == 401  # behavior unchanged: refused once, then stops
    text = _wire_text(caplog)
    assert "mobs_ws.wire" in text and "websockets.client" not in text
    assert "> GET /v1/ws/metar" in text and "Bearer [redacted]" in text
    assert TOKEN not in text and TOKEN not in caplog.text
    if query:
        assert "token=[redacted]" in text


def test_a_token_in_the_v2_url_is_redacted_in_debug_logs(caplog):
    async def go():
        server, port, hits = await _http_server(UNAUTHORIZED)
        try:
            client = MobsClient("us", "metar", token=TOKEN, url=f"ws://127.0.0.1:{port}/v2/ws?token={TOKEN}")
            with pytest.raises(MobsRefusedError):
                await asyncio.wait_for(client.run_forever(), 5)
        finally:
            server.close()
        return hits

    caplog.set_level(logging.DEBUG)
    assert len(asyncio.run(go())) == 1
    text = _wire_text(caplog)
    assert "> GET /v2/ws?token=[redacted]" in text and "Bearer [redacted]" in text
    assert TOKEN not in text and TOKEN not in caplog.text


def test_the_redaction_filter_covers_header_and_query_forms(caplog):
    caplog.set_level(logging.DEBUG, logger="mobs_ws.wire")
    wire = logging.getLogger("mobs_ws.wire")
    wire.debug("> GET %s HTTP/1.1", f"/v1/ws/metar?airports=KNYC&token={TOKEN}&snapshot=true")
    wire.debug("> %s: %s", "Authorization", f"Bearer {TOKEN}")
    wire.debug("> Authorization: bearer %s", TOKEN)
    wire.debug("url %(url)s", {"url": f"wss://host/v2/ws?TOKEN={TOKEN}#x"})
    wire.debug("100% plain text, nothing to redact")
    messages = [r.getMessage() for r in caplog.records]
    assert messages == ["> GET /v1/ws/metar?airports=KNYC&token=[redacted]&snapshot=true HTTP/1.1",
                        "> Authorization: Bearer [redacted]", "> Authorization: Bearer [redacted]",
                        "url wss://host/v2/ws?TOKEN=[redacted]#x", "100% plain text, nothing to redact"]
    assert TOKEN not in caplog.text and v2mod.wire_log is mobs_ws.client.wire_log


def test_4403_after_a_sandbox_error_frame_names_the_v1_client():
    # The server's grant re-read: a key that became a grandfathered Sandbox key gets the handshake body as an
    # error frame (no id), then 4403.
    sandbox_frame = {"type": "error", "code": "websocket_not_in_plan", "message": SANDBOX_BODY["message"],
                     "plan": "sandbox", "legacy_ws": "/v1/ws/metar"}

    async def handler(ws):
        await send(ws, hello())
        await recv(ws)
        await send(ws, sandbox_frame)
        await ws.close(4403, "plan does not include the WebSocket")

    async def go():
        async with serve(handler, "127.0.0.1", 0) as server:
            client = MobsClient("us", "metar", token=TOKEN, url=url(server.sockets[0].getsockname()[1]))
            with pytest.raises(MobsRefusedError) as info:
                await asyncio.wait_for(client.run_forever(), 5)
            return info.value

    error = asyncio.run(go())
    assert error.close_code == 4403 and error.code == "websocket_not_in_plan" and error.is_legacy_key
    assert "MetarClient" in str(error) and "--v1" in str(error) and SANDBOX_BODY["message"] in str(error)
    assert error.legacy_ws == "/v1/ws/metar" and error.body["message"] == SANDBOX_BODY["message"]


def test_the_4403_branch_names_the_v1_client_only_for_a_sandbox_frame():
    client = MobsClient(token=TOKEN, url=url(1))

    def ended(frame):
        out = v2mod._Outcome()
        out.close_code, out.close_reason, out.access_error = 4403, "plan does not include the WebSocket", frame
        return client._next_step(out)

    sandbox = ended({"type": "error", "code": "websocket_not_in_plan", "plan": "sandbox", "message": "m"})
    assert sandbox.is_legacy_key and "MetarClient" in str(sandbox) and "--v1" in str(sandbox)
    for body in (TRIAL_BODY, PLAN_REQUIRED_BODY):
        frame = {"type": "error", "code": body["error"], **{k: v for k, v in body.items() if k != "error"}}
        error = ended(frame)
        assert error.message == body["message"] and not error.is_legacy_key
        assert "MetarClient" not in str(error) and "--v1" not in str(error)


def test_4429_waits_for_the_cooldown(monkeypatch):
    monkeypatch.setattr(v2mod, "COOLDOWN_4429_S", 0.4)
    opened: list[float] = []

    async def handler(ws):
        opened.append(time.monotonic())
        await send(ws, hello())
        if len(opened) == 1:
            await ws.close(4429, "too many messages")
            return
        await ws.wait_closed()

    async def go():
        async with serve(handler, "127.0.0.1", 0) as server:
            client = MobsClient(token=TOKEN, url=url(server.sockets[0].getsockname()[1]))
            client._backoff = 0.01
            task = asyncio.create_task(client.run_forever())
            await until(lambda: len(opened) == 2)
            client.stop()
            await asyncio.wait_for(task, 5)

    asyncio.run(go())
    assert opened[1] - opened[0] >= 0.4


def test_the_next_wait_follows_the_close_code_and_refusal():
    client = MobsClient(token=TOKEN, url=url(1))

    def outcome(**kw):
        out = v2mod._Outcome()
        for key, value in kw.items():
            setattr(out, key, value)
        return out

    waits = []
    for _ in range(8):
        waits.append(client._next_step(outcome(close_code=1006)))
    assert 0.5 <= waits[0] <= 1.0 and all(w <= 60.0 for w in waits) and max(waits) >= 30.0  # capped at 60, jittered
    client._backoff = 1.0
    assert client._next_step(outcome(close_code=4429)) >= 15.0
    assert client._next_step(outcome(refusal={"status": 503, "retry_after_s": 5.0, "body": {}})) >= 5.0
    assert client._next_step(outcome(refusal={"status": 429, "retry_after_s": 30.0, "body": {}})) >= 30.0
    assert isinstance(client._next_step(outcome(refusal={"status": 500, "retry_after_s": None, "body": {}})), float)
    ended = client._next_step(outcome(close_code=4403, close_reason="API key revoked"))
    assert isinstance(ended, MobsRefusedError) and ended.close_code == 4403 and "API key revoked" in ended.message
    refused = client._next_step(outcome(refusal={"status": 404, "code": None, "message": None, "body": {}}))
    assert isinstance(refused, MobsRefusedError)
    client._ever_hello = True  # /v2/ws answered before: a 404 now is a rollout, retried
    assert isinstance(client._next_step(outcome(refusal={"status": 404, "body": {}})), float)
    healthy = outcome(close_code=1001, hello_at=0.0, ended_at=100.0)
    client._backoff = 60.0
    assert client._next_step(healthy) <= 1.0  # a socket that stayed up resets the backoff


# ---- state kept from frames --------------------------------------------------------------------------------------


def test_notices_and_records_update_the_client_state():
    client = MobsClient(token=TOKEN, url=url(1))
    client._on_notice({"type": "notice", "code": "plan_changed", "plan": "core", "station_scope": "us",
                       "removed": {"metar": ["CYYZ"]}, "active": {"metar": {"stations": "us", "count": 29}}})
    assert client.plan == "core" and client.station_scope == "us" and client.active["metar"]["count"] == 29
    client._on_notice({"type": "notice", "code": "subscription_trimmed", "reason": "not_in_plan",
                       "removed": {"direct": ["CYYZ"]}, "active": {}})
    assert client.active == {}
    client._on_notice({"type": "notice", "code": "station_late", "station": "KNYC", "seq": 1})
    assert "KNYC" in client.late
    client._on_notice({"type": "notice", "code": "station_recovered", "station": "KNYC", "seq": 2})
    assert client.late == {}
    client._on_notice({"type": "notice", "code": "forecast_run_ready", "model": "gfs", "run_time": "2026-12-21T12:00:00Z"})
    assert client.forecast_runs["gfs"]["run_time"] == "2026-12-21T12:00:00Z"

    assert client._book("metar", metar(minute=51))
    assert not client._book("metar", metar(minute=21))  # an older report never replaces a newer one
    assert client._book("direct", {"icao": "KNYC", "obs_time": "2026-12-21T19:51:00+00:00", "early_versions": "e1"})
    assert client._book("metar", metar(minute=51, hour=19))  # the official report retires the early print
    assert "KNYC" not in client.latest["direct"]
    dsm = {"icao": "KATL", "lst_date": "2026-12-21", "report_kind": "intermediate", "through_lst": "1700", "revision": 1}
    assert client._book("dsm", dsm) and not client._book("dsm", {**dsm, "revision": 0})
    old_cli = {"icao": "KATL", "climate_date": "2026-11-01", "issuance_type": "final", "issuance_time": "2026-11-02T06:00:00Z"}
    new_cli = {**old_cli, "climate_date": "2026-12-21", "issuance_time": "2026-12-22T06:00:00Z"}
    assert client._book("cli", old_cli) and client._book("cli", new_cli)
    assert list(client.latest["cli"]) == [("KATL", "2026-12-21")]  # older days are pruned
    assert client._book("forecast", {"station": "KSEA", "model": "gfs", "run_time": "2026-12-21T12:00:00Z", "revision": 0})
    assert client._book("datis", {"icao": "KATL", "type": "arr", "issued_at": "2026-12-21T17:52:00Z", "versions": "v"})
    assert client._book("hf", {"icao": "KORD", "obs_time": "2026-12-21T17:55:00Z"})
    assert client._book("a_future_product", {"station": "KSEA", "x": 1})
    assert not client._book("metar", None)


def test_is_legacy_refusal_tells_sandbox_from_trial():
    assert is_legacy_refusal(SANDBOX_BODY) and is_legacy_refusal({"status": 403, "body": SANDBOX_BODY})
    assert is_legacy_refusal({"type": "error", "code": "websocket_not_in_plan", "plan": "sandbox", "message": "m"})
    assert not is_legacy_refusal(TRIAL_BODY) and not is_legacy_refusal(PLAN_REQUIRED_BODY)
    assert not is_legacy_refusal(None) and not is_legacy_refusal("websocket_not_in_plan")
