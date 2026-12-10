"""D171: the owner's match page ranks team patterns on the market consensus."""
from engine.api.match_detail import patterns_for, retain_matches_pattern
from engine.eval import team_patterns as tp
from engine.eval.consensus_slips import consensus_pattern_scores
from tests.test_team_patterns import rec


def _rows():
    return [rec("home", "unbeaten", 12, 12, 0.60, team="Ajax"),   # record gap +0.40
            rec("home", "win", 10, 12, 0.45, team="Ajax"),        # record gap +0.38
            rec("away", "concede_1", 11, 12, 0.60, team="PSV"),
            rec("home", "score_1goal", 12, 12, 0.70, team="Ajax"),
            rec("home", "score_2goals", 10, 12, 0.35, team="Ajax")]


def test_without_scores_ranking_is_unchanged():
    view = tp.select_view(_rows())
    assert view["top_results"][0]["event"] == "unbeaten"
    assert tp.select_view(_rows(), scores={}) == view


def test_most_likely_standout_market_picks_the_top_result():
    scores = {("home", "win", "home"): 0.80}       # unbeaten's market is below the rule
    view = tp.select_view(_rows(), scores)
    assert view["top_results"][0]["event"] == "win"
    shown = [r["event"] for key in ("also", "see_all") for r in view[key]]
    assert "unbeaten" in shown


def test_standout_markets_pick_the_attack_defence_pair():
    rows = _rows() + [rec("away", "concede_2", 8, 12, 0.35, team="PSV")]
    plain = tp.select_view(rows)
    assert [r["event"] for r in plain["top_attack_defence"]] == ["score_2goals", "concede_2"]
    scores = {("home", "score_1goal", "home"): 0.90, ("away", "concede_1", "away"): 0.85}
    view = tp.select_view(rows, scores)
    assert [r["event"] for r in view["top_attack_defence"]] == ["score_1goal", "concede_1"]


def test_records_still_have_to_qualify():
    rows = _rows() + [rec("away", "win", 2, 6, 0.20, team="PSV")]   # Larisa-style 2/6
    view = tp.select_view(rows, {("away", "win", "away"): 0.75})
    every = [r for key in ("top_results", "top_attack_defence", "also", "see_all") for r in view[key]]
    assert ("away", "win") not in {(r["side"], r["event"]) for r in every}


def test_scores_need_a_scored_market_and_a_record_above_base():
    fixture = {"home": "Ajax", "away": "PSV", "bayesian": [
        {"side": "home", "team": "Ajax", "event": "win", "context": "home", "k": 9, "n": 10, "base_rate": 0.45},
        {"side": "home", "team": "Ajax", "event": "unbeaten", "context": "all", "k": 5, "n": 10, "base_rate": 0.70},
        {"side": "away", "team": "PSV", "event": "concede_1", "context": "away", "k": 9, "n": 10, "base_rate": 0.6},
        {"side": "away", "team": "PSV", "event": "draw", "context": "away", "k": 6, "n": 10, "base_rate": 0.25}]}
    fixture["bayesian"] += [{"side": "away", "team": "PSV", "event": "win", "context": "away",
                             "k": 7, "n": 10, "base_rate": 0.3},
                            {"side": "away", "team": "PSV", "event": "unbeaten", "context": "all",   # 2/6-style
                             "k": 4, "n": 10, "base_rate": 0.35}]
    cons = {"Ajax Win": {"scored": True, "_prob": 0.74, "_gap": 0.2},
            "Ajax Double Chance": {"scored": True, "_prob": 0.9, "_gap": 0.1},   # record below base
            "Ajax Over 0.5": {"scored": False, "_prob": 0.9, "_gap": 0.3},       # one model
            "PSV Win": {"scored": True, "_prob": 0.6, "_gap": 0.3},              # under 70%
            "PSV Double Chance": {"scored": True, "_prob": 0.9, "_gap": 0.3}}    # record too weak
    assert consensus_pattern_scores(fixture, cons) == {("home", "win", "home"): 0.74}

    cons["Ajax Win"]["_gap"] = 0.05                                               # under +8
    assert consensus_pattern_scores(fixture, cons) == {}


def test_owner_gets_the_consensus_patterns():
    sections = {"patterns": {"default_view": "all", "who": "public"},
                "patterns_consensus": {"default_view": "all", "who": "owner"}}
    assert patterns_for(sections)["who"] == "public"
    assert patterns_for(sections, "consensus")["who"] == "owner"
    assert patterns_for({"patterns": {"who": "public"}}, "consensus")["who"] == "public"
    assert retain_matches_pattern(sections, "consensus")["who"] == "owner"


def test_records_without_a_market_keep_their_record_gap():
    # Led at half-time has no market: it competes on its own league gap (owner,
    # 2026-12-10: "not registered with other models ... follow the current rules").
    rows = _rows() + [rec("home", "halftime_win", 9, 12, 0.30, team="Ajax")]   # record gap +0.45
    assert tp.select_view(rows)["top_results"][0]["event"] == "halftime_win"
    assert tp.select_view(rows, {})["top_results"][0]["event"] == "halftime_win"
    # only a record on a standout-grade consensus market goes ahead of it
    assert tp.select_view(rows, {("home", "win", "home"): 0.72})["top_results"][0]["event"] == "win"
