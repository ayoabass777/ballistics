"""D172: the owner's match page Goals outlook uses the market consensus."""
from engine.api.match_detail import goals_for
from engine.eval.consensus_slips import consensus_goals


def _cons(prob, gap, scored=True, n=2, comparison="above", rate=0.6):
    return {"scored": scored, "_prob": prob, "_gap": gap, "n_models": n,
            "league_rate": rate, "league_comparison": comparison}


def _dc(market, prob, comparison="above"):
    return {"market": market, "probability": prob, "league_rate": 0.6,
            "league_rate_context": "all", "league_comparison": comparison}


FIX = {"home": "Ajax", "away": "PSV", "league": "Eredivisie", "dixon_coles": [
    _dc("Ajax Over 0.5", 0.90), _dc("Match Over 1.5", 0.84),
    _dc("Match Goals 1-4", 0.75), _dc("Ajax Win", 0.70)]}


def test_consensus_chances_replace_dixon_coles_and_standouts_lead():
    cons = {"Match Over 1.5": _cons(0.79, 0.05),            # consensus, under +8
            "PSV Over 0.5": _cons(0.72, 0.12),              # meets the standout rule
            "Match Under 4.5": _cons(0.95, 0.10),           # never on the page
            "Ajax Double Chance": _cons(0.90, 0.20),        # not a goals market
            "Ajax Over 0.5": _cons(0.90, 0.3, scored=False, n=1)}
    rows = consensus_goals(FIX, cons, rates={})["rows"]
    assert [(r["market"], r["probability"], r["n_models"]) for r in rows] == [
        ("PSV Over 0.5", 0.72, 2),        # standout tier first
        ("Ajax Over 0.5", 0.9, 1),        # one model: today's Dixon-Coles row
        ("Match Over 1.5", 0.79, 2)]      # consensus chance, not Dixon-Coles' 0.84


def test_no_markets_hides_the_card():
    assert consensus_goals({"home": "A", "away": "B"}, {}, rates={}) is None


def test_owner_gets_the_consensus_goals():
    sections = {"goals": {"who": "public"}, "goals_consensus": {"who": "owner"}}
    assert goals_for(sections)["who"] == "public"
    assert goals_for(sections, "consensus")["who"] == "owner"
    assert goals_for({"goals": {"who": "public"}}, "consensus")["who"] == "public"
