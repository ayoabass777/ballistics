"""D168 ships owner-only: the public Discover keeps single-model scoring, the
consensus variant is stored beside it and served only when asked for."""
import pytest

from engine.api.discover import assemble, discover_json, snapshot
from engine.eval.consensus_slips import (
    LEGACY_STANDOUT_MIN_SCORE, attach_discover_picks, select_rolling_standouts)
from datetime import datetime, timezone

LG = "Czech Liga (Czech-Republic)"
NOW = datetime(2026, 10, 14, 12, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def _dc(monkeypatch):
    monkeypatch.setattr("engine.eval.consensus_slips._dc_consensus_probs",
                        lambda fx, rates: dict(fx.get("_dc") or {}))
    monkeypatch.setattr("engine.eval.consensus_slips.calibration_floor", lambda: 0.6)


def fixture():
    # Single-model: Over 2.5 at 72% is +30 over the league. Consensus: Zlin
    # Double Chance at 80% (+20) is the likely pick.
    return {"fixture_id": 1, "home": "Zlin", "away": "Slavia Praha", "league": "Czech Liga",
            "country": "Czech-Republic", "kickoff": "2026-10-15T18:00:00Z", "mismatch": [],
            "dixon_coles": [{"market": "Match Over 2.5", "probability": 0.72, "league_gap": 0.30,
                             "league_comparison": "well_above"}],
            "_dc": {"Zlin Double Chance": 0.80, "Match Over 2.5": 0.45},
            "bayesian": [{"team": "Zlin", "event": "unbeaten", "context": "home", "side": "home",
                          "k": 9, "n": 10, "base_rate": 0.6, "league_comparison": "well_above",
                          "primary": True, "posterior_raw": 0.80, "posterior_calibrated": 0.80,
                          "alpha": 18.0, "beta": 7.0, "league_gap": 0.3}]}


RATES = {(LG, "unbeaten", "home"): {"rate": 0.60, "rows": 144},
         (LG, "Over_2_5", "all"): {"rate": 0.42, "rows": 288}}


def run_both(fx):
    attach_discover_picks([fx], [], None, RATES, mode="legacy")
    attach_discover_picks([fx], [], None, RATES, mode="consensus", suffix="_consensus",
                          update_shortlist=False)
    return fx


def test_public_keeps_single_model_and_owner_gets_consensus():
    fx = run_both(fixture())
    assert fx["discover_pick"]["market"] == "Match Over 2.5"           # legacy: biggest DC gap
    assert fx["discover_pick"]["score"] == pytest.approx(0.30)
    assert fx["discover_pick_consensus"]["market"] == "Zlin Double Chance"
    assert fx["discover_pick_consensus"]["consensus"]["probability"] == pytest.approx(0.80)


def test_rolling_standouts_use_each_variants_bar():
    fx = run_both(fixture())
    pub = select_rolling_standouts([fx], now=NOW)
    own = select_rolling_standouts([fx], now=NOW, suffix="_consensus")
    assert pub["minimum_score"] == LEGACY_STANDOUT_MIN_SCORE and pub["minimum_probability"] is None
    assert own["minimum_probability"] == 0.70
    assert [r["pick"]["market"] for r in pub["items"]] == ["Match Over 2.5"]
    assert [r["pick"]["market"] for r in own["items"]] == ["Zlin Double Chance"]


def test_api_serves_consensus_only_when_asked_and_falls_back():
    fx = run_both(fixture())
    payload = {"discovery": snapshot(fx), "discovery_consensus": snapshot(fx, suffix="_consensus")}
    pub = assemble([{"payload": payload}], now=NOW)
    own = assemble([{"payload": payload}], now=NOW, variant="consensus")
    assert pub["lists"]["standouts"][0]["pick"]["market"] == "Match Over 2.5"
    assert own["lists"]["standouts"][0]["pick"]["market"] == "Zlin Double Chance"
    old_run = assemble([{"payload": {"discovery": payload["discovery"]}}], now=NOW, variant="consensus")
    assert old_run["lists"]["standouts"][0]["pick"]["market"] == "Match Over 2.5"


def test_unknown_variant_is_rejected():
    with pytest.raises(ValueError):
        discover_json(None, variant="nope")
