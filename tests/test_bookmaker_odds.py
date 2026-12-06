"""D170: bookmaker prices next to our chances."""
from datetime import date, datetime, timezone

import pytest

from engine.eval import bookmaker_odds as bo


def _bet(bid, **values):
    return {"id": bid, "values": [{"value": k, "odd": v} for k, v in values.items()]}


def _bets():
    return [
        _bet(bo.MATCH_WINNER, Home="1.50", Draw="4.00", Away="6.00"),
        _bet(bo.DOUBLE_CHANCE, **{"Home/Draw": "1.10", "Draw/Away": "2.40", "Home/Away": "1.25"}),
        _bet(bo.GOALS_OU, **{"Over 2.5": "1.80", "Under 2.5": "2.00", "Over 4.5": "5.00", "Under 4.5": "1.15"}),
        _bet(bo.HOME_TOTAL, **{"Over 0.5": "1.10", "Under 0.5": "6.00"}),
        _bet(bo.BTTS, Yes="1.90", No="1.90"),
        _bet(bo.EXACT_GOALS, **{"0": "10", "1": "5", "2": "4", "3": "4.5", "4": "7", "5": "12", "more 6": "20"}),
    ]


def test_fair_markets_removes_the_margin():
    m = bo.fair_markets(_bets(), "Ajax", "PSV")
    s = 1 / 1.5 + 1 / 4 + 1 / 6
    assert m["Ajax Win"] == (1.5, pytest.approx((1 / 1.5) / s))
    assert m["PSV Win"][1] == pytest.approx((1 / 6) / s)
    # Double Chance comes from the fair Match Winner, odds from the DC market
    assert m["Ajax Double Chance"] == (1.10, pytest.approx((1 / 1.5 + 1 / 4) / s))
    assert m["PSV Double Chance"][0] == 2.40
    over = (1 / 1.8) / (1 / 1.8 + 1 / 2.0)
    assert m["Match Over 2.5"] == (1.80, pytest.approx(over))
    assert m["Match Under 2.5"] == (2.00, pytest.approx(1 - over))
    assert m["Match Under 4.5"][0] == 1.15
    assert m["Ajax Over 0.5"][0] == 1.10
    assert m["BTTS Yes"] == (1.90, pytest.approx(0.5))
    assert "PSV Over 0.5" not in m          # no away-total market
    assert "Match Over 1.5" not in m        # line not offered


def test_goals_1_4_from_exact_goals_has_no_price():
    m = bo.fair_markets(_bets(), "Ajax", "PSV")
    imp = {k: 1 / v for k, v in {"0": 10, "1": 5, "2": 4, "3": 4.5, "4": 7, "5": 12, "more 6": 20}.items()}
    odds, p = m["Match Goals 1-4"]
    assert odds is None
    assert p == pytest.approx(sum(imp[k] for k in "1234") / sum(imp.values()))


def test_fair_markets_skips_incomplete_or_bad_prices():
    m = bo.fair_markets([_bet(bo.MATCH_WINNER, Home="1.50", Draw="1.00", Away="6.00"),
                         _bet(bo.EXACT_GOALS, **{"1": "5", "2": "4"})], "A", "B")
    assert m == {}


@pytest.mark.parametrize("market,hg,ag,hit", [
    ("Ajax Win", 2, 1, True), ("PSV Win", 2, 1, False), ("PSV Double Chance", 1, 1, True),
    ("Match Over 2.5", 2, 1, True), ("Match Under 2.5", 2, 1, False), ("Match Under 4.5", 3, 2, False),
    ("Ajax Over 1.5", 1, 3, False), ("PSV Over 1.5", 1, 3, True), ("BTTS Yes", 0, 2, False),
    ("Match Goals 1-4", 0, 0, False), ("Match Goals 1-4", 2, 2, True), ("Corners Over 9.5", 1, 1, None),
])
def test_outcome(market, hg, ag, hit):
    assert bo.outcome(market, "Ajax", "PSV", hg, ag) is hit


def test_odds_rows_keeps_only_markets_we_priced():
    chances = [{"fixture_id": 7, "market": "Ajax Win", "home": "Ajax", "away": "PSV"},
               {"fixture_id": 7, "market": "Match Goals 1-4", "home": "Ajax", "away": "PSV"},
               {"fixture_id": 8, "market": "BTTS Yes", "home": "X", "away": "Y"}]   # no api id
    odds = {700: {"update": "2026-12-06T10:00:00+00:00",
                  "bookmakers": [{"id": 4, "name": "Pinnacle", "bets": _bets()},
                                 {"id": 8, "name": "Bet365", "bets": _bets()[:1]}]}}
    rows = bo.odds_rows(chances, {7: 700}, odds)
    got = {(r["bookmaker"], r["market"]): r for r in rows}
    assert set(got) == {("Pinnacle", "Ajax Win"), ("Pinnacle", "Match Goals 1-4"), ("Bet365", "Ajax Win")}
    assert got[("Pinnacle", "Ajax Win")]["api_fixture_id"] == 700
    assert got[("Pinnacle", "Match Goals 1-4")]["odds"] is None


def test_fetch_odds_pages_through_each_day(monkeypatch):
    monkeypatch.setattr(bo, "REQUEST_PAUSE", 0)
    calls = []

    def get(path, params):
        calls.append((path, params["date"], params["page"]))
        fid = hash((params["date"], params["page"])) % 10_000
        return {"errors": [], "paging": {"current": params["page"], "total": 2},
                "response": [{"fixture": {"id": fid}}]}

    out = bo.fetch_odds([date(2026, 12, 6), date(2026, 12, 7)], get)
    assert calls == [("/odds", "2026-12-06", 1), ("/odds", "2026-12-06", 2),
                     ("/odds", "2026-12-07", 1), ("/odds", "2026-12-07", 2)]
    assert len(out) == 4


def test_fetch_odds_raises_on_api_errors(monkeypatch):
    monkeypatch.setattr(bo, "REQUEST_PAUSE", 0)
    with pytest.raises(RuntimeError, match="requests"):
        bo.fetch_odds([date(2026, 12, 6)], lambda p, q: {"errors": {"requests": "limit"}, "response": []})


def test_chance_rows_only_fixtures_in_the_window(monkeypatch):
    import engine.eval.consensus_slips as cs
    monkeypatch.setattr(cs, "market_consensus", lambda f, rates: {
        "Match Over 1.5": {"probability": 0.8, "n_models": 2, "models": {"a": 0.8}, "league_rate": 0.7, "scored": True}})
    now = datetime(2026, 12, 6, 12, tzinfo=timezone.utc)
    analysis = [{"fixture_id": 1, "kickoff": "2026-12-06T11:00:00+00:00", "home": "A", "away": "B"},   # started
                {"fixture_id": 2, "kickoff": "2026-12-07T15:00:00Z", "home": "C", "away": "D"},
                {"fixture_id": 3, "kickoff": "2026-12-12T15:00:00+00:00", "home": "E", "away": "F"},   # too far
                {"fixture_id": 4, "kickoff": None}]
    rows = bo.chance_rows(analysis, {}, now)
    assert [(r["fixture_id"], r["market"], r["home"]) for r in rows] == [(2, "Match Over 1.5", "C")]


def test_graded_prefers_pinnacle_and_report_bands():
    books = [{"id": 4, "odds": 1.30, "p": 0.74}, {"id": 8, "odds": 1.36, "p": 0.72}, {"id": 11, "odds": None, "p": 0.6}]
    rows = bo.graded([(1, "Ajax Win", 0.85, 3, True, "Ajax", "PSV", 2, 0, books),
                      (2, "Ajax Win", 0.85, 3, True, "Ajax", "PSV", 0, 0, [{"id": 8, "odds": 1.4, "p": 0.70},
                                                                            {"id": 9, "odds": 1.5, "p": 0.66}]),
                      (3, "Corners", 0.9, 1, True, "Ajax", "PSV", 1, 0, books),
                      (4, "Ajax Win", 0.9, 1, True, "Ajax", "PSV", None, None, books)])
    assert [(r["fixture_id"], r["benchmark"], r["market_p"], r["best_odds"], r["bet365_odds"], r["hit"]) for r in rows] == [
        (1, "pinnacle", 0.74, 1.36, 1.36, 1.0), (2, "median", pytest.approx(0.68), 1.5, 1.4, 0.0)]
    text = bo.report(rows)
    assert "2 graded markets" in text and "+10 or more" in text
    assert bo.report([]) == "No graded markets yet."


def test_outcome_with_overlapping_team_names():
    assert bo.outcome("Inter Miami Win", "Inter", "Inter Miami", 0, 1) is True
    assert bo.outcome("Inter Miami Over 0.5", "Inter", "Inter Miami", 2, 0) is False
    assert bo.outcome("Inter Win", "Inter", "Inter Miami", 2, 0) is True
