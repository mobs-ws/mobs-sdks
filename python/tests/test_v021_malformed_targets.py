"""A forecast target the server would refuse as a whole is refused by the SDK before it is sent (0.21.0)."""
from __future__ import annotations

import pytest

from mobs_ws import forecast_channel, forecast_history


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
