"""0.23.0: the docs lead with /v2/ws, keep a migration and a legacy section, and carry no banned public wording."""

from __future__ import annotations

import re
import tomllib
from pathlib import Path

import mobs_ws

ROOT = Path(__file__).resolve().parent.parent
README = (ROOT / "README.md").read_text(encoding="utf-8")
ROOT_README = (ROOT.parent / "README.md").read_text(encoding="utf-8")
CHANGELOG = (ROOT.parent / "CHANGELOG.md").read_text(encoding="utf-8")
NEW_MODULES = [ROOT / "src" / "mobs_ws" / name for name in ("v2.py", "rest.py", "__main__.py", "_version.py", "__init__.py")]


def test_version_description_and_changelog():
    project = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]
    assert project["version"] == mobs_ws.__version__ == "0.23.0"
    assert "/v2/ws" in project["description"] and project["dependencies"] == ["websockets>=17.3"]
    assert CHANGELOG.index("## 0.23.0") < CHANGELOG.index("## 0.22.0")


def test_the_readmes_lead_with_v2_and_keep_migration_and_legacy_sections():
    quick = README.index("## Quickstart: `/v2/ws`")
    assert quick < README.index("## Migrating from `MetarClient`") < README.index("## Legacy `/v1/ws/metar` (`MetarClient`)")
    assert "MobsClient(stations=" in README[quick:quick + 600] and "MetarClient" not in README[quick:quick + 600]
    for phrase in ("application heartbeat", "is_legacy_key", "legacy_ws", "share one connection pool", "mobs-ws --v1",
                   "MobsREST", "PlanError", "RateLimitedError", "history_not_in_plan", "snapshot_only", "since_seq",
                   "replay_truncated", "Retry-After", "4429", "4403"):
        assert phrase in README, phrase
    assert "wss://mobs.ws/v2/ws" in ROOT_README and "MobsClient" in ROOT_README and "mobs-ws --v1" in ROOT_README
    assert ROOT_README.index("/v2/ws") < ROOT_README.index("/v1/ws/metar")


def test_no_banned_public_wording():
    banned = ["de" + "lay", "authori" + "tative", "low" + "-latency", "early " + "CLI", "faster " + "CLI",
              "Weather" + "Pulse", "Bar" + "on", "Predict" + ".fun", "atis" + ".info", "M" + "GM", "KC" + "QT",
              "metar" + r"\." + "ws", "coming " + "soon"]
    pattern = re.compile("|".join(banned), re.I)
    for path in [ROOT / "README.md", ROOT.parent / "README.md", ROOT.parent / "CHANGELOG.md", ROOT / "pyproject.toml",
                 *NEW_MODULES, *(ROOT / "tests").glob("test_v023_*.py")]:
        text = path.read_text(encoding="utf-8").replace("https://mobs.ws", "").replace("mobs.ws", "")
        assert not pattern.findall(text), (path.name, pattern.findall(text))


def test_the_heartbeat_is_described_without_the_servers_idle_timer():
    section = README[README.index("Heartbeat:"):README.index("Backoff:")]
    assert "application heartbeat" in section and "idle" not in section.lower() and "60 seconds" not in section
