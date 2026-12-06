"""D169: each match leads with its most likely qualifying market, not the biggest gap."""
import numpy as np

from engine.api.discover import leading_pick, snapshot
from engine.eval.consensus_slips import _normalise_market, match_pick
from engine.eval.predict_dixon_coles import markets_from_matrix


def c(prob, league, models, scored=True):
    return {"probability": prob, "_prob": prob, "league_rate": league,
            "league_gap": round(prob - league, 4), "_gap": prob - league,
            "models": models, "n_models": len(models), "scored": scored,
            "league_comparison": "above"}


def test_consensus_pick_is_most_likely_not_biggest_gap():
    cons = {"A Win": c(0.72, 0.45, {"dixon_coles": 0.75, "bayesian": 0.69}),          # gap +27
            "A Double Chance": c(0.88, 0.70, {"dixon_coles": 0.9, "bayesian": 0.86}),  # gap +18
            "Match Under 4.5": c(0.93, 0.88, {"dixon_coles": 0.93, "bayesian": 0.93})}  # gap +5: fails +8
    p = match_pick(cons)
    assert (p["market"], p["source"]) == ("A Double Chance", "consensus")


def test_falls_back_to_single_model_when_no_consensus_market_qualifies():
    cons = {"A Win": c(0.66, 0.45, {"dixon_coles": 0.62, "mismatch": 0.70}),          # consensus < 70%
            "Match Under 4.5": c(0.90, 0.86, {"dixon_coles": 0.90}, scored=False),
            "Match Over 1.5": c(0.74, 0.76, {"dixon_coles": 0.74}, scored=False)}     # below league
    p = match_pick(cons)
    assert (p["market"], p["source"], p["probability"]) == ("Match Under 4.5", "dixon_coles", 0.90)


def test_bayesian_alone_never_backs_the_fallback():
    assert match_pick({"A Win": c(0.80, 0.45, {"bayesian": 0.80}, scored=False)}) is None


def test_dc_prices_under_4_5_but_keeps_it_out_of_the_pool():
    P = np.full((10, 10), 0.01)
    m = markets_from_matrix(P / P.sum(), "A", "B")
    assert 0 < m["Match Under 4.5"] < 1 and m["Match Under 4.5"] > m["Match Under 3.5"]
    assert _normalise_market("dixon_coles", "Match Under 4.5") is None
    assert _normalise_market("dixon_coles", "Match Under 3.5") == "Match Under 3.5"


def test_snapshot_carries_the_pick_and_matches_preview_uses_it():
    f = {"fixture_id": 1, "home": "A", "away": "B", "kickoff": "2026-12-06T15:00:00+00:00",
         "discover_sections_consensus": {"goals": {"list": "goals", "market": "Match Over 2.5",
                                                   "probability": 0.7, "score": 0.2}},
         "match_pick_consensus": {"list": "goals", "source": "consensus",
                                  "market": "A Double Chance", "probability": 0.88}}
    data = snapshot(f, suffix="_consensus")
    assert leading_pick(data)["market"] == "A Double Chance"
    assert "preview" not in snapshot(f)                     # pre-D169 rows: old highlight
    f["match_pick_consensus"] = None
    assert leading_pick(snapshot(f, suffix="_consensus")) is None


def test_team_pattern_can_lead_when_it_is_most_likely():
    cons = {"Match Under 4.5": c(0.86, 0.84, {"dixon_coles": 0.86}, scored=False)}
    pats = [{"team": "A", "event": "clean_sheet", "context": "home", "k": 9, "n": 10,
             "shrunk_rate": 0.88, "base_rate": 0.30},
            {"team": "B", "event": "loss", "context": "away", "k": 9, "n": 9,
             "shrunk_rate": 0.95, "base_rate": 0.97}]                     # below its base
    p = match_pick(cons, pats)
    assert (p["list"], p["source"], p["team"], p["event"]) == ("patterns", "pattern", "A", "clean_sheet")


def test_consensus_still_beats_a_more_likely_pattern():
    cons = {"A Double Chance": c(0.80, 0.60, {"dixon_coles": 0.8, "bayesian": 0.8})}
    pats = [{"team": "A", "event": "score_1goal", "context": "all", "k": 17, "n": 17,
             "shrunk_rate": 0.93, "base_rate": 0.70}]
    assert match_pick(cons, pats)["source"] == "consensus"


def test_team_record_needs_eight_points_over_the_league():
    cons = {"Match Over 1.5": c(0.74, 0.72, {"dixon_coles": 0.74}, scored=False)}
    near = [{"team": "A", "event": "Under_4_5", "context": "all", "k": 16, "n": 17,
             "shrunk_rate": 0.93, "base_rate": 0.88}]                    # +5: not enough
    assert match_pick(cons, near)["source"] == "dixon_coles"
    clear = [{**near[0], "base_rate": 0.85}]                             # +8
    assert match_pick(cons, clear)["source"] == "pattern"


def test_public_and_owner_get_the_same_match_pick(monkeypatch):
    from engine.eval.consensus_slips import attach_discover_picks
    monkeypatch.setattr("engine.eval.consensus_slips._dc_consensus_probs",
                        lambda fx, rates: {"A Double Chance": 0.85})
    monkeypatch.setattr("engine.eval.consensus_slips.calibration_floor", lambda: 0.6)
    lg = "L (C)"
    fx = {"fixture_id": 1, "home": "A", "away": "B", "league": "L", "country": "C",
          "kickoff": "2026-12-07T15:00:00Z", "mismatch": [], "dixon_coles": [],
          "bayesian": [{"team": "A", "event": "unbeaten", "context": "home", "side": "home", "k": 9, "n": 10,
                        "base_rate": 0.6, "league_comparison": "well_above", "primary": True,
                        "posterior_raw": 0.8, "posterior_calibrated": 0.8}]}
    rates = {(lg, "unbeaten", "home"): {"rate": 0.6, "rows": 144}}
    attach_discover_picks([fx], [], None, rates, mode="legacy")
    attach_discover_picks([fx], [], None, rates, mode="consensus", suffix="_consensus", update_shortlist=False)
    assert fx["match_pick"] == fx["match_pick_consensus"]
    assert fx["match_pick"]["market"] == "A Double Chance"
    assert leading_pick(snapshot(fx))["market"] == "A Double Chance"
