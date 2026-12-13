"""A forecast target the server would refuse as a whole is refused by the SDK before it is sent (0.21.0)."""
from __future__ import annotations

import asyncio
import json

import pytest

from mobs_ws import MetarClient, forecast_channel, forecast_history


@pytest.mark.parametrize("name", ["LAX", "coinbase", "kalshi2", "", "k lax", "polymarket-uk", "mobs.fcst.lax", "klax-1"])
def test_a_malformed_name_is_a_valueerror_not_a_frame(name):
    with pytest.raises(ValueError):
        forecast_channel(name)


@pytest.mark.parametrize("name,channel", [("KLAX", "mobs.fcst.klax"), ("klax", "mobs.fcst.klax"), ("mobs.fcst.KJFK", "mobs.fcst.kjfk"),
                                          ("kalshi", "mobs.fcst.kalshi"), ("polymarket", "mobs.fcst.polymarket"),
                                          ("Polymarket-US", "mobs.fcst.polymarket-us"), ("K1A2", "mobs.fcst.k1a2")])
def test_the_good_names_still_pass(name, channel):
    assert forecast_channel(name) == channel


@pytest.mark.parametrize("name", ["kalshi", "LAX", "polymarket-us", ""])
def test_history_is_per_station(name):
    with pytest.raises(ValueError):
        forecast_history("https://example.invalid", "tok", name)


class _Ws:
    def __init__(self):
        self.sent = []

    async def send(self, text):
        self.sent.append(json.loads(text))


@pytest.mark.parametrize("bad", ["LAX", "coinbase"])
def test_a_name_the_strict_check_refuses_sends_and_stores_nothing_at_any_entry_point(bad):
    async def go():
        c = MetarClient(["KNYC"], token="t", url="wss://mobs.ws/v1/ws/metar", forecasts=["KLAX"])
        c._ws = _Ws()
        before = (list(c.forecasts), list(c.channels))
        calls = (
            lambda: c.subscribe(["KJFK"], forecasts=["KJFK", bad]),
            lambda: c.subscribe_forecasts(["KJFK", bad]),
            lambda: c.unsubscribe_forecasts([bad]),
            lambda: c.unsubscribe(forecasts=["KJFK", bad]),
            lambda: c.subscribe_channels(["mobs.metar.kjfk", "mobs.fcst." + bad]),
            lambda: c.unsubscribe_channels(["mobs.metar.kjfk", "mobs.fcst." + bad]),
            lambda: c.subscribe(["KJFK"], channels=["mobs.fcst." + bad]),
        )
        for call in calls:
            with pytest.raises(ValueError):
                await call()
        return c, before

    c, before = asyncio.run(go())
    assert c._ws.sent == []
    assert (c.forecasts, c.channels) == before


@pytest.mark.parametrize("bad", ["LAX", "coinbase"])
def test_the_constructor_refuses_a_name_the_strict_check_refuses(bad):
    with pytest.raises(ValueError):
        MetarClient(["KNYC"], token="t", forecasts=["KLAX", bad])
