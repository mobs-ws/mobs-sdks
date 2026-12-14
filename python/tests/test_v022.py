"""0.22.0: HRRR (the per-day valid_from / valid_through fields and the history cursor)."""

from __future__ import annotations

import json

import pytest

import mobs_ws
from mobs_ws import ForecastDay, ForecastRecord, forecast_history
from mobs_ws import client as mc

HRRR_DAY = {"date": "2026-12-13", "basis": "local", "tmax_c": "8.4", "tmax_f": "47.1", "tmax_sampled_c": "8.4",
            "tmin_c": "1.0", "tmin_f": "33.8", "tmin_sampled_c": "1.0", "step_h": 1, "samples": 11,
            "day_complete": False, "valid_from": "2026-12-13T13:00:00Z", "valid_through": "2026-12-13T23:00:00Z"}


def test_version():
    assert mobs_ws.__version__ == "0.22.0"


def test_hrrr_day_fields_round_trip_and_other_models_keep_their_shape():
    day = ForecastDay.from_dict(HRRR_DAY)
    assert (day.valid_from, day.valid_through) == ("2026-12-13T13:00:00Z", "2026-12-13T23:00:00Z")
    assert day.to_dict() == HRRR_DAY
    gfs = {k: v for k, v in HRRR_DAY.items() if k not in ("valid_from", "valid_through")}
    plain = ForecastDay.from_dict(gfs)
    assert plain.valid_from is None and plain.valid_through is None
    assert plain.to_dict() == gfs and "valid_from" not in plain.to_dict()
    odd = ForecastDay.from_dict({**HRRR_DAY, "valid_from": None, "valid_through": 5})
    assert odd.valid_from is None and odd.valid_through is None
    hash(day)


def test_hrrr_record_parses_with_its_days():
    rec = {"station": "KNYC", "model": "hrrr", "run_time": "2026-12-13T13:00:00Z", "revision": 1, "days": [HRRR_DAY],
           "hourly": None, "attribution": "High-Resolution Rapid Refresh (HRRR) 3 km"}
    record = ForecastRecord.from_dict(rec)
    assert record.model == "hrrr" and record.days[0].valid_from == "2026-12-13T13:00:00Z"


def test_history_before_cursor(monkeypatch):
    seen = []

    def fake(target, token, unredirected=False):
        seen.append(target)
        return 200, {"station": "KNYC", "model": "hrrr", "runs": []}

    monkeypatch.setattr(mc, "_get_json", fake)
    forecast_history("https://mobs.ws", "tok", "knyc", model="hrrr", limit=5, before="2026-12-13T18:00:00Z")
    assert seen[-1] == "https://mobs.ws/v1/forecast/KNYC/runs?model=hrrr&limit=5&before=2026-12-13T18%3A00%3A00Z"
    forecast_history("https://mobs.ws", "tok", "KNYC")
    assert "before" not in seen[-1]
    for bad in ("yesterday", "2026-12-13 18:00:00", 5):
        with pytest.raises(ValueError):
            forecast_history("https://mobs.ws", "tok", "KNYC", before=bad)
    assert len(seen) == 2


def test_hrrr_is_accepted_as_a_model_id_and_named_in_the_docs():
    assert mc._check_models(["HRRR", "gfs"]) == ["hrrr", "gfs"]
    import pathlib

    readme = (pathlib.Path(__file__).resolve().parents[1] / "README.md").read_text()
    assert "valid_from" in readme and "HRRR forecasts are on Platform and Pro." in readme
    assert "de" + "layed" not in readme.lower() and json.dumps(HRRR_DAY)
