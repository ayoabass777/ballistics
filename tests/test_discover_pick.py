"""D71 Discover pick: one card per fixture, scored on one scale across lists."""
import pytest

from engine.eval.consensus_slips import (
    record_holds_up,
    _build_elo_gap_shortlist,
    aggregate_elo_gap_group,
    league_big_dogs_trusted,
    wilson_lower,
    attach_discover_picks,
    discover_candidates,
    elo_group_win_rate,
    league_win_rate,
    DISCOVER_GOALS_WEIGHT,
    STANDOUT_MIN_SCORE,
)


@pytest.fixture(autouse=True)
def _consensus_inputs(monkeypatch):
    """D168: DC chances come from the fixture's `_dc` dict (no runtime maps) and
    every Bayesian posterior in these tests is inside the calibration map."""
    monkeypatch.setattr("engine.eval.consensus_slips._dc_consensus_probs",
                        lambda fx, rates: dict(fx.get("_dc") or {}))
    monkeypatch.setattr("engine.eval.consensus_slips.calibration_floor", lambda: 0.6)


def belief(team, event, prob, k=9, n=10, base=0.4, side="home", comparison="well_above"):
    """A primary Bayesian row: a team record and the model's calibrated chance."""
    return with_posterior({"team": team, "event": event, "context": side, "side": side, "k": k, "n": n,
                           "base_rate": base, "league_comparison": comparison, "primary": True,
                           "display_eligible": True,
                           "posterior_raw": prob, "posterior_calibrated": prob})

LG = "Czech Liga (Czech-Republic)"
RATES = {(LG, "win", "all"): {"rate": 0.394, "rows": 288},
         (LG, "win", "home"): {"rate": 0.45, "rows": 144}}
GROUP = {"win_rate": 0.753, "matches": 2943, "bands": [
    {"band": "250-300", "min": 250, "max": 300, "matches": 1200, "win_rate": 0.70},
    {"band": "300-400", "min": 300, "max": 400, "matches": 1300, "win_rate": 0.76},
    {"band": "400+", "min": 400, "max": None, "matches": 60, "win_rate": 0.90},
], "by_league": [
    {"league": "Czech Liga", "country": "Czech-Republic", "matches": 200, "won": 160,
     "win_rate": 0.80, "win_rate_low": 0.75, "meets_min": True},
    {"league": "Super League", "country": "China", "matches": 12, "won": 11,
     "win_rate": 0.917, "win_rate_low": 0.70, "meets_min": False},
]}


def fixture(**kw):
    base = {"fixture_id": 1, "home": "Zlin", "away": "Slavia Praha",
            "league": "Czech Liga", "country": "Czech-Republic",
            "dixon_coles": [], "bayesian": [], "mismatch": []}
    return {**base, **kw}


def pattern(team, event, k, n, base, comparison="well_above", eligible=True):
    return with_posterior({"team": team, "event": event, "context": "all", "k": k, "n": n,
                           "base_rate": base, "league_comparison": comparison,
                           "display_eligible": eligible})

def with_posterior(row, prior=15.0):
    """Fields real Bayesian rows carry, so the D171 record test can run."""
    k, n, base = row["k"], row["n"], row["base_rate"]
    if base is None or not n:
        return row
    return {**row, "alpha": prior * base + k, "beta": prior * (1 - base) + n - k,
            "league_gap": round(k / n - base, 4)}



def test_band_rate_used_and_thin_band_falls_back():
    assert elo_group_win_rate(320, GROUP) == (0.76, "band 300-400")
    assert elo_group_win_rate(501, GROUP) == (0.753, "all big dogs")  # 60 < 100
    assert elo_group_win_rate(300, GROUP) == (0.70, "band 250-300")   # upper inclusive
    assert elo_group_win_rate(320, None) == (None, "unavailable")


def test_league_win_rate_falls_back_to_all_games():
    fx = fixture()
    assert league_win_rate(fx, "Zlin", RATES)["context"] == "home"
    away = league_win_rate(fx, "Slavia Praha", RATES)
    assert (away["context"], away["rate"]) == ("all", 0.394)
    assert league_win_rate(fx, "Nobody", {}) is None


def test_strength_beats_goals_when_its_gap_is_larger():
    rates = {**RATES, (LG, "win", "away"): {"rate": 0.30, "rows": 144},
             (LG, "score_2goals", "away"): {"rate": 0.40, "rows": 144}}
    fx = fixture(_dc={"Slavia Praha Win": 0.80, "Slavia Praha Over 1.5": 0.72},
                 bayesian=[belief("Slavia Praha", "score_2goals", 0.68, side="away")])
    short = [{"fixture_id": 1, "favourite": "Slavia Praha", "underdog": "Zlin",
              "elo_gap": 501}]
    attach_discover_picks([fx], short, GROUP, rates)
    pick = fx["discover_pick"]
    # D168: DC alone prices the favourite's Win here; one model is not a consensus,
    # so strength keeps its league-record score but cannot be the standout.
    assert pick["list"] == "goals" and pick["market"] == "Slavia Praha Over 1.5"
    assert pick["score"] == pytest.approx((0.72 + 0.68) / 2 - 0.40)
    assert pick["consensus"]["models"] == {"bayesian": 0.68, "dixon_coles": 0.72}
    assert short[0]["league_big_dog_matches"] == 200 and short[0]["league_record_ok"]
    assert short[0]["discover_score"] == pytest.approx(0.75 - 0.30, abs=1e-4)

    # A second model on the Win makes strength a consensus item; it now leads.
    fx = fixture(_dc={"Slavia Praha Win": 0.80, "Slavia Praha Over 1.5": 0.72},
                 bayesian=[belief("Slavia Praha", "score_2goals", 0.68, side="away"),
                           belief("Slavia Praha", "win", 0.70, side="away")])
    short = [{"fixture_id": 1, "favourite": "Slavia Praha", "underdog": "Zlin",
              "elo_gap": 501}]
    attach_discover_picks([fx], short, GROUP, rates)
    pick = fx["discover_pick"]
    assert pick["list"] == "strength" and pick["score"] == pytest.approx(0.75 - 0.30)
    assert pick["big_dog"] == "Slavia Praha"
    assert pick["runner_up"]["score"] == pytest.approx(0.75 - 0.30, abs=1e-4)  # the win record, same market
    assert short[0]["discover_score"] == pick["score"]
    assert short[0]["league_win_context"] == "away"


def test_small_pattern_samples_are_shrunk_below_larger_records():
    fx = fixture(bayesian=[pattern("Zlin", "winless", 9, 9, 0.6056),
                           pattern("Zlin", "concede_1", 28, 30, 0.60)])
    cands = {c["event"]: c for c in discover_candidates(fx, None, None, RATES)}
    # D167 strengths: winless 20 -> 9/9 raw +39 to +12.2; concede_1 45 -> 28/30 raw +33 to +13.3
    assert cands["concede_1"]["score"] == pytest.approx((28 + 45 * 0.60) / 75 - 0.60, abs=1e-4)
    assert cands["winless"]["score"] == pytest.approx((9 + 20 * 0.6056) / 29 - 0.6056, abs=1e-4)
    assert cands["concede_1"]["score"] > cands["winless"]["score"]
    attach_discover_picks([fx], [], None, RATES)
    assert fx["discover_pick"] is None          # no model prices these markets: section only


def test_long_run_centre_moves_the_pattern_score():
    """D167: the same 14/16 season record scores higher for a team whose earlier
    record agrees, lower for one whose earlier record says the opposite."""
    def score(centre):
        row = dict(pattern("Zlin", "win", 14, 16, 0.40), prior_centre=centre)
        return discover_candidates(fixture(bayesian=[row]), None, None, RATES)[0]
    avg, strong, weak = score(0.40), score(0.55), score(0.32)
    assert strong["score"] > avg["score"] > weak["score"]
    assert strong["score"] == pytest.approx((14 + 20 * 0.55) / 36 - 0.40, abs=1e-4)
    assert strong["prior_centre"] == 0.55
    no_centre = discover_candidates(fixture(bayesian=[pattern("Zlin", "win", 14, 16, 0.40)]), None, None, RATES)[0]
    assert no_centre["score"] == avg["score"]   # rows without a centre fall back to the base


def test_mirror_tie_goes_to_the_favourite():
    rates = {**RATES, (LG, "unbeaten", "away"): {"rate": 0.60, "rows": 144}}
    fx = fixture(_dc={"Slavia Praha Double Chance": 0.85},
                 bayesian=[belief("Zlin", "winless", 0.90, 18, 18, 0.59),
                           belief("Slavia Praha", "unbeaten", 0.90, 18, 18, 0.59, side="away")],
                 mismatch=[{"market": "Slavia Praha Win", "gap": 501}])
    attach_discover_picks([fx], [], None, rates)
    # Both records mean "Slavia Praha Double Chance": same consensus score.
    assert fx["discover_pick"]["team"] == "Slavia Praha"
    assert fx["discover_pick"]["score"] == pytest.approx(0.875 - 0.60)


def test_ineligible_rows_are_skipped_and_no_standout_gives_no_card():
    fx = fixture(
        dixon_coles=[
            {"market": "Slavia Praha Win", "probability": 0.73, "league_gap": 0.39,
             "league_comparison": "well_above"},           # DC win never shown
            {"market": "Match Over 2.5", "probability": 0.60, "league_gap": 0.10,
             "league_comparison": "above"},                # below 65% bar
            {"market": "Match Over 1.5", "probability": 0.80, "league_gap": -0.02,
             "league_comparison": "typical"}],
        bayesian=[pattern("Zlin", "loss", 5, 5, 0.3, "too_few_matches"),
                  pattern("Zlin", "draw", 1, 9, 0.2, eligible=False)])
    attach_discover_picks([fx], [], None, RATES)
    assert fx["discover_pick"] is None


def test_group_rows_aggregate_per_band_and_skip_volatile_leagues():
    rows = [("A", "X", 100, 70, 20, "250-300"), ("A", "X", 50, 40, 5, "400+"),
            ("B", "Y", 999, 1, 1, "300-400"), ("C", "Z", 10, 9, 0, "250-300")]
    g = aggregate_elo_gap_group(rows, {("A", "X"), ("C", "Z")}, 250, 0.27)
    assert (g["matches"], g["won"], g["drew"], g["lost"]) == (160, 119, 25, 16)
    lg = {r["league"]: r for r in g["by_league"]}
    assert set(lg) == {"A", "C"}                       # volatile league B excluded
    assert lg["A"]["matches"] == 150 and lg["A"]["meets_min"]
    assert lg["C"]["win_rate"] == 0.9 and not lg["C"]["meets_min"]
    assert lg["C"]["win_rate_low"] < lg["C"]["win_rate"]
    bands = {b["band"]: b for b in g["bands"]}
    assert bands["250-300"]["matches"] == 110 and bands["300-400"]["matches"] == 0
    assert bands["400+"]["win_rate"] == 0.8


def test_thin_league_record_gets_no_strength_score():
    fx = fixture(league="Super League", country="China", home="Qingdao", away="Beijing")
    short = [{"fixture_id": 1, "favourite": "Beijing", "underdog": "Qingdao", "elo_gap": 320}]
    rates = {("Super League (China)", "win", "away"): {"rate": 0.27, "rows": 200}}
    attach_discover_picks([fx], short, GROUP, rates)
    assert fx["discover_pick"] is None               # 11 of 12 is not enough history
    assert short[0]["league_big_dog_matches"] == 12 and not short[0]["league_record_ok"]
    assert short[0]["discover_score"] is None


def test_wilson_lower_is_pessimistic_and_tightens_with_sample():
    assert wilson_lower(9, 10) < 0.9
    assert wilson_lower(90, 100) > wilson_lower(9, 10)
    assert wilson_lower(0, 0) == 0.0


def test_big_dog_label_needs_sixty_percent_lower_bound():
    assert league_big_dogs_trusted({"meets_min": True, "win_rate_low": 0.68})
    assert not league_big_dogs_trusted({"meets_min": True, "win_rate_low": 0.466})  # Belgium
    assert not league_big_dogs_trusted({"meets_min": False, "win_rate_low": 0.72})
    assert not league_big_dogs_trusted(None)


def test_shortlist_drops_untrusted_leagues_only_when_record_is_loaded():
    def fx(fid, league, country):
        return {"fixture_id": fid, "home": f"H{fid}", "away": f"F{fid}", "league": league,
                "country": country, "kickoff": "2026-10-10 12:00:00+00:00",
                "mismatch": [{"market": f"F{fid} Win", "gap": 320, "probability": 0.8}]}
    vol = {("Czech Liga", "Czech-Republic"): {"matches": 500, "upset_rate": 0.24},
           ("Jupiler Pro League", "Belgium"): {"matches": 500, "upset_rate": 0.25}}
    group = {"by_league": [
        {"league": "Czech Liga", "country": "Czech-Republic", "meets_min": True, "win_rate_low": 0.68},
        {"league": "Jupiler Pro League", "country": "Belgium", "meets_min": True, "win_rate_low": 0.466}]}
    fixtures = [fx(1, "Czech Liga", "Czech-Republic"), fx(2, "Jupiler Pro League", "Belgium")]
    assert [p["fixture_id"] for p in _build_elo_gap_shortlist(fixtures, vol, group=group)] == [1]
    assert len(_build_elo_gap_shortlist(fixtures, vol)) == 2   # no record → old rule


def test_pattern_without_a_market_is_section_only():
    """D168: an event no model prices as a market (draw, clean sheet, ...) keeps
    its record score for the Patterns section but is never the standout."""
    fx = fixture(bayesian=[pattern("Zlin", "score_2plus", 14, 14, 0.4, eligible=False)])
    attach_discover_picks([fx], [], None, RATES)
    assert fx["discover_pick"] is None
    sec = fx["discover_sections"]["patterns"]
    assert sec["event"] == "score_2plus" and not sec["standout_eligible"]
    assert sec["score"] == pytest.approx(0.6 * 7 / 22, abs=1e-4)


def test_historical_pattern_still_requires_sample_and_baseline():
    fx = fixture(bayesian=[pattern("Zlin", "score_2plus", 5, 5, 0.1, eligible=False),
                           pattern("Zlin", "unbeaten", 9, 9, None, eligible=False)])
    attach_discover_picks([fx], [], None, RATES)
    assert fx["discover_pick"] is None


@pytest.mark.parametrize("section", ["strength", "goals", "patterns"])
@pytest.mark.parametrize("delta,qualifies", [(-1e-5, False), (0.0, True), (1e-5, True)])
def test_standout_cutoff_is_inclusive_before_rounding(monkeypatch, section, delta, qualifies):
    score = STANDOUT_MIN_SCORE + delta
    monkeypatch.setattr("engine.eval.consensus_slips.discover_candidates",
                        lambda *args, **kw: [{"list": section, "score": score,
                                              "standout_eligible": True,
                                              "consensus": {"probability": 0.8}}])
    fixtures = [fixture(fixture_id=i) for i in range(7)]
    attach_discover_picks(fixtures, [], None, RATES)
    # Seven qualifying fixtures in the same section are all retained: no quota/cap.
    assert sum(f["discover_pick"] is not None for f in fixtures) == (7 if qualifies else 0)


def test_below_cutoff_pattern_remains_a_section_candidate():
    from engine.eval.consensus_slips import discover_candidates
    fx = fixture(bayesian=[pattern("Zlin", "winless", 9, 9, 0.6056)])
    assert discover_candidates(fx, None, None, RATES)[0]["score"] > 0
    attach_discover_picks([fx], [], None, RATES)
    assert fx["discover_pick"] is None


# ── D81: no upset-rate gate, buffer, top flight only ─────────────────────
from engine.eval.consensus_slips import (  # noqa: E402
    big_dog_league_in, classify_big_dog_leagues, load_big_dog_state, save_big_dog_state)


def _rec(league, country, low, n=60):
    return {"league": league, "country": country, "matches": n, "won": int(n * 0.75),
            "win_rate": 0.75, "win_rate_low": low, "meets_min": n >= 30}


def test_classify_buffer_tier_and_floor():
    recs = [_rec("Eliteserien", "Norway", 0.656), _rec("Liga MX", "Mexico", 0.59),
            _rec("Premier League", "Belarus", 0.58), _rec("Premier League", "Belarus2", 0.55),
            _rec("Eerste Divisie", "Netherlands", 0.615), _rec("Virsliga", "Latvia", 0.80),
            _rec("Nowhere League", "Atlantis", 0.9), _rec("Superliga", "Denmark", 0.7, n=19)]
    tiers = {("Eliteserien", "Norway"): 1, ("Liga MX", "Mexico"): 1,
             ("Premier League", "Belarus"): 1, ("Premier League", "Belarus2"): 1,
             ("Eerste Divisie", "Netherlands"): 2}
    prev = {"Premier League (Belarus)", "Premier League (Belarus2)"}
    got = {(r["league"], r["country"]): r for r in classify_big_dog_leagues(recs, tiers, prev)}
    assert got[("Eliteserien", "Norway")]["status"] == "in"
    assert got[("Liga MX", "Mexico")]["status"] == "out"            # 59% can't join
    assert got[("Premier League", "Belarus")]["held"]               # 58% stays (was in)
    assert got[("Premier League", "Belarus2")]["status"] == "out"   # 55% < 57% leaves
    assert "tier 2" in got[("Eerste Divisie", "Netherlands")]["reason"]
    assert got[("Virsliga", "Latvia")]["status"] == "in"            # tier from overrides
    assert got[("Nowhere League", "Atlantis")]["reason"] == "tier unknown"
    assert got[("Superliga", "Denmark")]["status"] == "out"


def test_shortlist_ignores_upset_rate_when_classified():
    fx = {"fixture_id": 7, "home": "Kristiansund", "away": "Bodo/Glimt", "league": "Eliteserien",
          "country": "Norway", "kickoff": "2026-10-10 14:00:00+00:00",
          "mismatch": [{"market": "Bodo/Glimt Win", "gap": 332, "probability": 0.8}]}
    vol = {("Eliteserien", "Norway"): {"matches": 1517, "upset_rate": 0.271}}
    group = {"by_league": [], "big_dog_leagues": [
        {"league": "Eliteserien", "country": "Norway", "status": "in"}]}
    assert [p["favourite"] for p in _build_elo_gap_shortlist([fx], vol, group=group)] == ["Bodo/Glimt"]
    assert _build_elo_gap_shortlist([fx], vol) == []        # fallback keeps the 27% rule
    assert big_dog_league_in(group, "Eliteserien", "Norway")


def test_state_round_trip(tmp_path):
    path = tmp_path / "state.json"
    assert load_big_dog_state(path) == set()
    save_big_dog_state({"big_dog_leagues": [
        {"league": "Ligue 1", "country": "France", "status": "in"},
        {"league": "Liga MX", "country": "Mexico", "status": "out"}]}, path)
    assert load_big_dog_state(path) == {"Ligue 1 (France)"}


def test_goals_standout_needs_seventy_percent():
    rates = {**RATES, (LG, "score_2goals", "away"): {"rate": 0.28, "rows": 144},
             (LG, "Over_1_5", "all"): {"rate": 0.49, "rows": 288}}
    fx = fixture(_dc={"Slavia Praha Over 1.5": 0.6686, "Match Over 1.5": 0.70},
                 bayesian=[belief("Slavia Praha", "score_2goals", 0.6686, side="away",
                                  comparison="typical"),
                           belief("Zlin", "Over_1_5", 0.70, comparison="typical"),
                           belief("Slavia Praha", "Over_1_5", 0.70, side="away",
                                  comparison="typical")])
    cands = discover_candidates(fx, None, None, rates)
    goals = [c["market"] for c in cands if c["list"] == "goals"]
    assert goals == ["Match Over 1.5"]                  # 67% consensus is below the goals bar
    attach_discover_picks([fx], [], None, rates)
    # The team-goals record has the larger gap, but at 67% it is below the
    # standout chance floor (70%); it stays in the Patterns section.
    assert fx["discover_pick"]["market"] == "Match Over 1.5"
    assert fx["discover_sections"]["patterns"]["market"] == "Slavia Praha Over 1.5"


def test_strength_standout_not_limited_by_shortlist_cap():
    """A Big dog fixture beyond the 40-row shortlist still gets its strength pick."""
    from engine.eval.consensus_slips import _cap_elo_gap_shortlist
    vol = {("Czech Liga", "Czech-Republic"): {"matches": 500, "upset_rate": 0.2}}
    fixtures = [fixture(fixture_id=i, home=f"H{i}", away=f"A{i}", _dc={f"A{i} Win": 0.75},
                        kickoff="2030-01-01 12:00:00+00:00",
                        mismatch=[{"market": f"A{i} Win", "probability": 0.8,
                                   "gap": 465 - i * 3}])          # away (D137 -65): last 268, 45th
                for i in range(45)]
    full = _build_elo_gap_shortlist(fixtures, vol, limit=None, group=GROUP)
    capped = _cap_elo_gap_shortlist(full, limit=40, per_league_limit=50)
    assert len(full) == 45 and len(capped) == 40
    assert 44 not in {p["fixture_id"] for p in capped}
    rates = {**RATES, (LG, "win", "away"): {"rate": 0.30, "rows": 144}}
    attach_discover_picks(fixtures, full, GROUP, rates)
    assert fixtures[44]["discover_pick"]["list"] == "strength"
    assert fixtures[44]["discover_pick"]["consensus"]["models"] == {"dixon_coles": 0.75, "mismatch": 0.8}


# ── D168: market consensus ──────────────────────────────────────────────
from engine.eval.consensus_slips import event_market, market_consensus  # noqa: E402


def test_event_market_maps_records_to_the_market_they_mean():
    fx = fixture()
    assert event_market("loss", "Zlin", fx) == "Slavia Praha Win"
    assert event_market("winless", "Slavia Praha", fx) == "Zlin Double Chance"
    assert event_market("concede_1", "Zlin", fx) == "Slavia Praha Over 0.5"
    assert event_market("score_2goals", "Zlin", fx) == "Zlin Over 1.5"
    assert event_market("Over_2_5", "Zlin", fx) == "Match Over 2.5"
    assert event_market("BTTS", "Zlin", fx) == "BTTS Yes"
    for e in ("draw", "clean_sheet", "goalless", "halftime_win", "Under_1_5", "Over_4_5"):
        assert event_market(e, "Zlin", fx) is None


def test_consensus_averages_models_and_both_sides_of_a_bayesian_market():
    rates = {(LG, "win", "home"): {"rate": 0.45, "rows": 144}}
    fx = fixture(_dc={"Zlin Win": 0.50},
                 bayesian=[belief("Zlin", "win", 0.62),
                           belief("Slavia Praha", "loss", 0.70, side="away"),
                           dict(belief("Zlin", "win", 0.99), primary=False)],   # not primary: ignored
                 mismatch=[{"market": "Zlin Win", "probability": 0.75}])
    c = market_consensus(fx, rates)["Zlin Win"]
    assert c["models"] == {"bayesian": 0.66, "dixon_coles": 0.5, "mismatch": 0.75}
    assert c["probability"] == pytest.approx((0.66 + 0.50 + 0.75) / 3, abs=1e-4)
    assert c["league_rate"] == 0.45 and c["scored"]


def test_consensus_uses_raw_posterior_below_the_calibration_map():
    """Maps are fitted on recorded picks (raw ~0.6+) and clamp below that."""
    rates = {(LG, "win", "home"): {"rate": 0.45, "rows": 144}}
    row = dict(belief("Zlin", "win", 0.6156), posterior_raw=0.30)
    c = market_consensus(fixture(_dc={"Zlin Win": 0.40}, bayesian=[row]), rates)["Zlin Win"]
    assert c["models"]["bayesian"] == 0.30


def test_one_model_or_thin_league_is_not_scored():
    thin = {(LG, "win", "home"): {"rate": 0.45, "rows": 10}}
    fx = fixture(_dc={"Zlin Win": 0.50}, bayesian=[belief("Zlin", "win", 0.62)])
    assert not market_consensus(fx, thin)["Zlin Win"]["scored"]
    full = {(LG, "win", "home"): {"rate": 0.45, "rows": 144}}
    assert not market_consensus(fixture(_dc={"Zlin Win": 0.50}), full)["Zlin Win"]["scored"]


def test_record_against_the_market_does_not_carry_its_consensus():
    """A 1/7 win record is not evidence for a Win, however high the models put it."""
    rates = {(LG, "win", "away"): {"rate": 0.20, "rows": 144}}
    fx = fixture(_dc={"Slavia Praha Win": 0.45},
                 bayesian=[belief("Slavia Praha", "win", 0.45, 1, 7, 0.20, side="away")])
    attach_discover_picks([fx], [], None, rates)
    assert fx["discover_pick"] is None
    assert "patterns" not in fx["discover_sections"]


@pytest.mark.parametrize("prob,qualifies", [(0.6999, False), (0.70, True)])
def test_standout_needs_seventy_percent_consensus(prob, qualifies):
    """D168: a standout must be likely as well as above its league."""
    rates = {(LG, "win", "home"): {"rate": 0.35, "rows": 144}}
    fx = fixture(_dc={"Zlin Win": prob}, bayesian=[belief("Zlin", "win", prob, base=0.35)])
    attach_discover_picks([fx], [], None, rates)
    assert (fx["discover_pick"] is not None) is qualifies
    assert fx["discover_sections"]["patterns"]["market"] == "Zlin Win"   # section either way


def test_weak_record_does_not_carry_a_strong_market():
    """D171: Won 2/6 (league 20%) never rides on a strong Win consensus."""
    rates = {(LG, "win", "away"): {"rate": 0.20, "rows": 144}}
    weak = belief("Slavia Praha", "win", 0.60, k=2, n=6, base=0.20, side="away")
    # the engine is ~99% sure Larisa beats the league (long-run 13/19); the card's 2/6 is not
    weak.update(alpha=10.681, beta=15.319, league_confidence=0.9929)
    assert not record_holds_up(weak)
    assert record_holds_up({"k": 5, "n": 6, "base_rate": 0.20})
    fx = fixture(_dc={"Slavia Praha Win": 0.80}, bayesian=[weak],
                 mismatch=[{"market": "Slavia Praha Win", "gap": 501}])
    attach_discover_picks([fx], [], None, rates)
    item = fx["discover_sections"].get("patterns")
    assert item is None or (item["consensus"] is None and not item["standout_eligible"])
    assert fx["discover_pick"] is None
