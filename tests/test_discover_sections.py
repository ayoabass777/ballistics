"""D121: each Discover section ranks fixtures on their best item in that section."""
from datetime import datetime, timezone

import pytest

from engine.eval.consensus_slips import (
    attach_discover_picks, section_picks, select_rolling_sections,
)

NOW = datetime(2026, 10, 7, 12, tzinfo=timezone.utc)


def pat(team, event, k, n, base, comp="well_above"):
    return {"team": team, "event": event, "context": "all", "k": k, "n": n,
            "base_rate": base, "league_comparison": comp}


def dc(market, p, gap, comp="well_above"):
    return {"market": market, "probability": p, "league_gap": gap,
            "league_comparison": comp}


@pytest.fixture(autouse=True)
def _consensus_inputs(monkeypatch):
    """D168: DC chances come from the fixture's `_dc` dict (no runtime maps)."""
    monkeypatch.setattr("engine.eval.consensus_slips._dc_consensus_probs",
                        lambda f, rates: dict(f.get("_dc") or {}))
    monkeypatch.setattr("engine.eval.consensus_slips.calibration_floor", lambda: 0.6)


LK = "L (C)"


def belief(team, event, prob, k=9, n=10, base=0.35, side="away"):
    return with_posterior({"team": team, "event": event, "context": side, "side": side, "k": k, "n": n,
                           "base_rate": base, "league_comparison": "well_above", "primary": True,
                           "display_eligible": True,
                           "posterior_raw": prob, "posterior_calibrated": prob})

def with_posterior(row, prior=15.0):
    """Fields real Bayesian rows carry, so the D171 record test can run."""
    k, n, base = row["k"], row["n"], row["base_rate"]
    if base is None or not n:
        return row
    return {**row, "alpha": prior * base + k, "beta": prior * (1 - base) + n - k,
            "league_gap": round(k / n - base, 4)}



def fx(fid, kickoff="2026-10-08T12:00:00Z", **kw):
    base = {"fixture_id": fid, "home": "A", "away": "B", "league": "L", "country": "C",
            "kickoff": kickoff, "dixon_coles": [], "bayesian": [], "mismatch": []}
    return {**base, **kw}


def test_fixture_appears_in_every_section_it_qualifies_for():
    # Goals wins overall, but the fixture still gets its best pattern in Patterns.
    rates = {(LK, "score_2goals", "away"): {"rate": 0.40, "rows": 100},
             (LK, "win", "away"): {"rate": 0.30, "rows": 100}}
    f = fx(1, _dc={"B Over 1.5": 0.80, "B Win": 0.60},
           bayesian=[belief("B", "score_2goals", 0.80, 3, 3), belief("B", "win", 0.70),
                     belief("A", "loss", 0.60, 7, 10, side="home")])
    attach_discover_picks([f], [], None, rates)
    assert f["discover_pick"]["list"] == "goals"
    assert set(f["discover_sections"]) == {"goals", "patterns"}
    # B win and A loss both mean "B Win" (consensus 0.625); the first one shows.
    assert f["discover_sections"]["patterns"]["market"] == "B Win"
    assert f["discover_sections"]["patterns"]["score"] == pytest.approx(0.325)


def test_goals_section_uses_75_floor_on_unrounded_probability():
    rates = {(LK, "score_1goal", "away"): {"rate": 0.45, "rows": 100}}
    for probability, included in [(0.74999, False), (0.75, True), (0.80, True)]:
        f = fx(1, _dc={"B Over 0.5": probability},
               bayesian=[belief("B", "score_1goal", probability)])
        attach_discover_picks([f], [], None, rates)
        assert ("goals" in f["discover_sections"]) is included
        assert f["discover_pick"]["list"] == "goals"  # standout floor unchanged


def test_goals_section_reselects_best_eligible_market_and_excludes_typical():
    rates = {(LK, "score_2goals", "away"): {"rate": 0.39, "rows": 100},
             (LK, "Over_1_5", "all"): {"rate": 0.70, "rows": 200},
             (LK, "Under_3_5", "all"): {"rate": 0.87, "rows": 200}}
    under = [belief("A", "Under_3_5", .90, side="home"), belief("B", "Under_3_5", .90)]
    f = fx(1, _dc={"B Over 1.5": .74, "Match Over 1.5": .80, "Match Under 3.5": .90},
           bayesian=[belief("B", "score_2goals", .74), belief("A", "Over_1_5", .80, side="home"),
                     belief("B", "Over_1_5", .80)] + under)
    attach_discover_picks([f], [], None, rates)
    assert f["discover_sections"]["goals"]["market"] == "Match Over 1.5"
    f = fx(2, _dc={"Match Under 3.5": .90}, bayesian=under)
    attach_discover_picks([f], [], None, rates)
    assert "goals" not in f["discover_sections"]


def test_section_needs_score_above_zero_not_the_standout_floor():
    picks = section_picks([{"list": "patterns", "score": 0.05, "team": "A"},
                           {"list": "goals", "score": -0.02}], None, None)
    assert set(picks) == {"patterns"}


def test_ties_go_to_the_favourites_side():
    picks = section_picks([{"list": "patterns", "score": 0.2, "team": "A"},
                           {"list": "patterns", "score": 0.2, "team": "B"}], "B", "B")
    assert picks["patterns"]["team"] == "B" and picks["patterns"]["big_dog"] == "B"


def test_section_lists_rank_by_their_own_score_then_kickoff():
    data = []
    for fid, s, ko in [(1, 0.10, "2026-10-09T12:00:00Z"), (2, 0.30, "2026-10-09T12:00:00Z"),
                       (3, 0.10, "2026-10-08T12:00:00Z"), (4, 0.50, "2026-10-06T12:00:00Z")]:
        data.append(fx(fid, ko, discover_sections={"patterns": {"list": "patterns", "score": s}}))
    out = select_rolling_sections(data, now=NOW)
    assert [r["fixture_id"] for r in out["patterns"]["items"]] == [2, 3, 1]   # 4 already started
    assert out["goals"]["count"] == 0 and out["strength"]["count"] == 0


def test_same_window_as_standouts():
    data = [fx(1, "2026-10-14T00:00:00Z", discover_sections={"goals": {"list": "goals", "score": .2}})]
    out = select_rolling_sections(data, now=NOW)
    assert out["end_exclusive"] == "2026-10-14T00:00:00+00:00" and out["goals"]["count"] == 0
