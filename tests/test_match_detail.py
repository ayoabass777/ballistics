"""Full match page payload (engine.api.match_detail)."""
from datetime import datetime, timezone
import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from engine.api import forecast_records as records
from engine.api import match_detail as md
from engine.api.app import app

STRENGTH = {"home_team": {"overall": {"attack_rate": 0.9, "defense_rate": 1.6, "attack_shrunk": 1.05,
                                      "attack_pct": 21.9, "attack_rank": 14, "defense_rank": 12,
                                      "league_size": 16}},
            "away_team": {"overall": {"attack_rate": 0.8, "defense_rate": 2.0, "attack_rank": 15,
                                      "defense_rank": 15, "league_size": 16}}}


def pattern(side, event, k, n, base, team):
    a, b = 15 * base + k, 15 * (1 - base) + n - k
    return {"side": side, "team": team, "event": event, "k": k, "n": n, "alpha": a, "beta": b,
            "base_rate": base, "league_gap": round(k / n - base, 4), "league_comparison": "well_above",
            "display_eligible": False, "context": "all", "primary": True, "streak": 3,
            "posterior": 0.62}


FIXTURE = {
    "fixture_id": 90876, "home": "Pardubice", "away": "Zlin", "league": "Czech Liga",
    "country": "Czech-Republic", "home_team_id": 26815, "away_team_id": 26802, "league_id": 233,
    "strength": STRENGTH,
    "mismatch": [{"market": "Pardubice Over 0.5", "probability": 0.81, "gap": 136}],
    "dixon_coles": [
        {"market": "Match Goals 1-4", "probability": 0.8032, "raw": 0.79, "league_rate": 0.8481,
         "league_rate_context": "all", "league_comparison": "typical", "league_gap": -0.04},
        {"market": "Pardubice Win", "probability": 0.55, "league_comparison": "above"},
        {"market": "Pardubice Over 0.5", "probability": 0.7969, "league_rate": 0.7342,
         "league_rate_context": "home", "league_comparison": "above"},
        {"market": "Match Over 1.5", "probability": 0.70, "league_rate": 0.8,
         "league_rate_context": "all", "league_comparison": "too_few_matches"},
        {"market": "BTTS", "probability": 0.5, "league_comparison": "typical"},
    ],
    "bayesian": [pattern("away", "loss", 9, 10, 0.40, "Zlin")],
    "discover_pick": {"list": "patterns", "score": 0.2, "team": "Zlin", "event": "loss",
                      "shrunk_rate": 0.59},
}

EXPORT_RAW = {
    "run_ds": "2026-10-13",
    "fixture_analysis": [FIXTURE],
    "elo_gap_shortlist": [{"fixture_id": 60898, "favourite": "Rigas FS", "underdog": "Tukums",
                           "elo_gap": 467, "league_big_dog_won": 267, "league_big_dog_matches": 322}],
    "elo_gap_group": {"gap_min": 250, "big_dog_leagues": [
        {"league": "Czech Liga", "country": "Czech-Republic", "status": "in", "reason": "low ≥ 60%"},
        {"league": "Liga 2", "country": "X", "status": "out", "reason": "tier 2 (top flight only)"},
        {"league": "Small", "country": "Y", "status": "out", "reason": "< 30 Big dog matches"},
        {"league": "Wild", "country": "Z", "status": "out", "reason": "low < 60%"}]},
}


def context_payload(fixture_id=90876):
    return {"fixture": {"fixture_id": fixture_id, "league_id": 233, "league": "Czech Liga",
                        "country": "Czech-Republic", "kickoff_utc": "2026-10-17T13:00:00+00:00",
                        "home": "Pardubice", "away": "Zlin", "home_team_id": 26815,
                        "away_team_id": 26802, "home_crest_url": "https://x/crests/teams/a",
                        "away_crest_url": None},
            "standings_updated_at": "2026-10-12T00:00:00+00:00",
            "position": {"home": None, "away": None, "points_gap": None},
            "table": {"available": False, "standings_format": None, "groups": []},
            "h2h": {"meetings": 0, "games": []}}


class SectionTests(unittest.TestCase):
    def setUp(self):
        self.export = md.index_export(EXPORT_RAW)

    def test_strength_states(self):
        f = dict(FIXTURE)
        self.assertEqual(md.strength_section(f, self.export), {"state": "slight_favourite", "favourite": "Pardubice", "underdog": "Zlin", "level": "slight_edge"})
        self.assertEqual(md.strength_section(dict(f, mismatch=[]), self.export), {"state": "close"})
        self.assertIsNone(md.strength_section(dict(f, mismatch=[], strength=None), self.export))
        big = dict(f, fixture_id=60898)
        self.assertEqual(md.strength_section(big, self.export),
                         {"state": "big_dog", "favourite": "Rigas FS", "underdog": "Tukums"})
        wide = [{"gap": 300}]
        for league, country, why in (("Liga 2", "X", "top_flight_only"),
                                     ("Small", "Y", "not_enough_matches"),
                                     ("Wild", "Z", "unpredictable")):
            s = md.strength_section(dict(f, mismatch=wide, league=league, country=country), self.export)
            self.assertEqual(s, {"state": "no_label", "reason": why})

    def test_wide_gap_without_big_dog_permission_is_favourite(self):
        for league, country, reason in (("Liga 2", "X", "top_flight_only"),
                                        ("Small", "Y", "not_enough_matches"),
                                        ("Wild", "Z", "unpredictable")):
            for favourite, underdog in (("Zlin", "Pardubice"), ("Pardubice", "Zlin")):
                f = dict(FIXTURE, league=league, country=country,
                         mismatch=[{"market": favourite + " Win", "gap": 400}],
                         tiers={"home": "Top", "away": "Bottom"})
                result = md.strength_section(f, dict(self.export, home_edge=65))
                self.assertEqual(result["state"], "slight_favourite")
                self.assertEqual(result["level"], "favourite")
                self.assertEqual(result["favourite"], favourite)
                self.assertEqual(result["underdog"], underdog)
                self.assertEqual(result["reason"], reason)
                self.assertIn("tiers", result)

    def test_discover_big_dog_outside_capped_shortlist_matches_detail(self):
        fixture = dict(FIXTURE, mismatch=[{"market": "Zlin Win", "gap": 350}],
                       discover_sections={"strength": {"big_dog": "Zlin"}})
        export = md.index_export(dict(EXPORT_RAW, fixture_analysis=[fixture]))
        self.assertEqual(md.strength_section(fixture, export),
                         {"state": "big_dog", "favourite": "Zlin", "underdog": "Pardubice"})

    def test_slight_favourite_boundaries_and_missing_gap(self):
        for gap, state in [(100, "close"), (101, "slight_favourite"), (250, "slight_favourite")]:
            f = dict(FIXTURE, mismatch=[{"market": "Zlin Over 0.5", "gap": gap}])
            result = md.strength_section(f, self.export)
            self.assertEqual(result["state"], state)
            if state == "slight_favourite":
                self.assertEqual(result["favourite"], "Zlin")
                self.assertEqual(result["underdog"], "Pardubice")
        self.assertIsNone(md.strength_section(dict(FIXTURE, mismatch=[{"market": "Zlin Over 0.5"}]), self.export))

    def test_away_favourite_uses_venue_gap(self):
        # D137: Zlin is away; flat 265 - 65 = 200 is a slight favourite, not "no label".
        export = dict(self.export, home_edge=65)
        f = dict(FIXTURE, mismatch=[{"market": "Zlin Over 0.5", "gap": 265}])
        self.assertEqual(md.strength_section(f, export)["state"], "slight_favourite")
        self.assertEqual(md.strength_section(f, self.export)["level"], "favourite")   # wide gap without league permission

    def test_home_favourite_edge_depends_on_export_mode(self):
        # Pardubice (home) at flat 200: D137 exports (no mode) add +65 -> 265, above the
        # Big dog line; D166 exports (away_only) keep 200, a "favourite"-level slight favourite.
        f = dict(FIXTURE, mismatch=[{"market": "Pardubice Win", "gap": 200}])
        d137 = dict(self.export, home_edge=65)
        self.assertIn("reason", md.strength_section(f, d137))     # past the Big dog line
        d166 = dict(self.export, home_edge=65, edge_mode="away_only")
        s = md.strength_section(f, d166)
        self.assertEqual((s["state"], s["level"], s["favourite"]), ("slight_favourite", "favourite", "Pardubice"))
        self.assertNotIn("reason", s)
        away = dict(FIXTURE, mismatch=[{"market": "Zlin Win", "gap": 300}])   # 300 - 65 = 235
        self.assertNotIn("reason", md.strength_section(away, d166))

    def test_index_export_reads_edge_mode(self):
        self.assertEqual(md.index_export(EXPORT_RAW)["edge_mode"], "both")
        raw = dict(EXPORT_RAW, thresholds={"big_dog_home_edge": 65, "big_dog_edge_mode": "away_only"})
        self.assertEqual((md.index_export(raw)["home_edge"], md.index_export(raw)["edge_mode"]), (65, "away_only"))

    def test_slight_levels_and_tiers(self):
        export = dict(self.export, home_edge=65)
        tiers = {"home": "Bottom", "away": "Top"}
        f = dict(FIXTURE, mismatch=[{"market": "Zlin Win", "gap": 250}], tiers=tiers)   # away: 185
        self.assertEqual(md.strength_section(f, export),
                         {"state": "slight_favourite", "favourite": "Zlin", "underdog": "Pardubice",
                          "level": "favourite", "tiers": tiers})
        s = md.strength_section(dict(f, mismatch=[{"market": "Zlin Win", "gap": 240}]), export)   # 175
        self.assertEqual(s["level"], "slight_edge")
        big = md.strength_section(dict(FIXTURE, fixture_id=60898, tiers=tiers), export)
        self.assertEqual(big["tiers"], tiers)
        self.assertNotIn("tiers", md.strength_section(dict(f, tiers={"home": "Top"}), export))

    def test_strength_never_exposes_counts_or_gap(self):
        s = md.strength_section(dict(FIXTURE, fixture_id=60898), self.export)
        self.assertEqual(set(s), {"state", "favourite", "underdog"})

    def test_goals(self):
        g = md.goals_section(FIXTURE)
        self.assertEqual([r["market"] for r in g["rows"]],
                         ["Match Goals 1-4", "Pardubice Over 0.5", "Match Over 1.5"])
        self.assertNotIn("raw", g["rows"][0])
        self.assertIsNone(g["rows"][2]["league_rate"])          # too few league matches
        self.assertFalse(g["nothing_stands_out"])
        self.assertIsNone(md.goals_section(dict(FIXTURE, dixon_coles=[])))

    def test_form_rows_drop_internal_rates(self):
        rows = md.form_rows(STRENGTH)
        self.assertEqual(rows["home_team"]["overall"]["attack_rank"], 14)
        self.assertNotIn("attack_shrunk", rows["home_team"]["overall"])
        self.assertNotIn("attack_pct", rows["home_team"]["overall"])
        self.assertIsNone(rows["home_team"]["home"])

    def test_patterns_computed_for_older_exports(self):
        p = md.patterns_section(FIXTURE)
        self.assertEqual(p["all"]["top_results"][0]["label"], "Lost")
        self.assertNotIn("posterior", p["all"]["top_results"][0])

    def test_discover_hides_scores(self):
        self.assertEqual(md.discover_section(FIXTURE), {"list": "patterns", "team": "Zlin", "event": "loss"})


class LoadTests(unittest.TestCase):
    def test_latest_export_by_date_and_cache(self):
        with tempfile.TemporaryDirectory() as d:
            for ds in ("2026-10-12", "2026-10-13"):
                Path(d, f"consensus_slips_{ds}.json").write_text(json.dumps(dict(EXPORT_RAW, run_ds=ds)))
            Path(d, "consensus_slips_2026-10-14_draft.json").write_text("{}")
            path = md.latest_export_path(Path(d))
            self.assertEqual(path.name, "consensus_slips_2026-10-13.json")
            self.assertEqual(md.load_export(path)["run_ds"], "2026-10-13")
            self.assertIs(md.load_export(path), md.load_export(path))

    def test_no_export_dir(self):
        self.assertIsNone(md.latest_export_path(Path("/nonexistent")))


class FakeCursor:
    """Answers the two engine-store queries; Context is patched separately."""
    def __init__(self, ready=True, row=None):
        self.ready, self.row, self.calls = ready, row, []
        self._next = None
    def execute(self, sql, params=None):
        self.calls.append(sql)
        self._next = {"ready": self.ready} if "to_regclass" in sql else self.row
    def fetchone(self):
        return self._next


def stored_row(fid=90876):
    export = md.index_export(EXPORT_RAW)
    payload = json.loads(json.dumps(md.engine_sections(export["fixtures"][fid], export)))
    return {"run_ds": datetime(2026, 10, 13).date(),
            "finished_at": datetime(2026, 10, 14, 7, 5, tzinfo=timezone.utc), "payload": payload}


class BuildTests(unittest.TestCase):
    def build(self, cur, fid=90876):
        with patch.object(md.match_context, "build_context", return_value=context_payload(fid)):
            return md.build_match(cur, fid)

    def test_full_payload_from_store(self):
        p = self.build(FakeCursor(row=stored_row()))
        self.assertEqual(p["fixture"]["run_ds"], "2026-10-13")
        self.assertEqual(p["fixture"]["run_finished_at"], "2026-10-14T07:05:00+00:00")
        self.assertEqual(p["fixture"]["standings_updated_at"], "2026-10-12T00:00:00+00:00")
        self.assertEqual(p["strength"], {"state": "slight_favourite", "favourite": "Pardubice", "underdog": "Zlin", "level": "slight_edge"})
        self.assertEqual(p["patterns"]["all"]["top_results"][0]["label"], "Lost")
        self.assertEqual(p["context"]["form"]["away_team"]["overall"]["league_size"], 16)
        self.assertIn("h2h", p["context"])
        text = json.dumps(p)
        for secret in ("alpha", "posterior", "shrunk", "elo_gap", "league_confidence", "\"gap\""):
            self.assertNotIn(secret, text)

    def test_fixture_not_in_latest_run_keeps_context(self):
        row = dict(stored_row(), payload=None)          # latest run exists, fixture absent
        p = self.build(FakeCursor(row=row), fid=1)
        self.assertIsNone(p["fixture"]["run_ds"])
        self.assertIsNone(p["strength"])
        self.assertIsNone(p["patterns"])
        self.assertIsNotNone(p["context"]["h2h"])

    def test_store_not_created_or_empty(self):
        for cur in (FakeCursor(ready=False), FakeCursor(row=None)):
            p = self.build(cur)
            self.assertIsNone(p["goals"])
            self.assertIsNone(p["fixture"]["run_ds"])

    def test_reads_fixtures_most_recent_complete_run(self):
        sql = md.SECTIONS_SQL
        self.assertEqual(sql.count("status = 'complete'"), 2)
        self.assertIn("WHERE m.fixture_id = %(fixture_id)s", sql)
        self.assertIn("ORDER BY m.run_ds DESC LIMIT 1", sql)

    def test_latest_run_forecast_is_flagged_latest(self):
        p = self.build(FakeCursor(row=dict(stored_row(), from_latest_run=True)))
        self.assertIs(p["fixture"]["forecast_from_latest_run"], True)

    def test_after_kickoff_keeps_earlier_runs_forecast(self):
        p = self.build(FakeCursor(row=dict(stored_row(), from_latest_run=False)))
        self.assertIs(p["fixture"]["forecast_from_latest_run"], False)
        self.assertEqual(p["fixture"]["run_ds"], "2026-10-13")
        self.assertEqual(p["strength"]["state"], "slight_favourite")
        codes = [i["code"] for i in p["data_quality"]["issues"]]
        self.assertNotIn("engine_stale", codes)      # kickoff passed: old on purpose

    def build_with_status(self, status):
        context = context_payload(90876)
        context["fixture"]["fixture_status"] = status
        with patch.object(md.match_context, "build_context", return_value=context):
            return md.build_match_core(FakeCursor(row=stored_row()), 90876)

    def test_postponed_fixture_hides_saved_prediction(self):
        for status in ("PST", "CANC", "ABD", "SUSP", "INT", "AWD", "WO"):
            with self.subTest(status=status):
                p = self.build_with_status(status)
                self.assertEqual(p["fixture"]["fixture_status"], status)
                self.assertIsNone(p["strength"])
                self.assertIsNone(p["patterns"])
                self.assertIsNone(p["goals"])
                self.assertIsNone(p["fixture"]["run_ds"])

    def test_live_and_finished_fixture_keeps_pre_kickoff_forecast(self):
        # D152: the last pre-kickoff forecast stays on Match details after kickoff.
        for status in ("NS", "1H", "HT", "2H", "ET", "BT", "P", "LIVE", "FT", "AET", "PEN"):
            with self.subTest(status=status):
                p = self.build_with_status(status)
                self.assertIsNotNone(p["strength"])
                self.assertIsNotNone(p["fixture"]["run_ds"])

    def test_no_forecast_has_no_forecast_flag(self):
        p = self.build(FakeCursor(row=dict(stored_row(), payload=None, from_latest_run=None)), fid=1)
        self.assertIsNone(p["fixture"]["forecast_from_latest_run"])

    def test_unknown_fixture(self):
        with patch.object(md.match_context, "build_context", return_value=None):
            self.assertIsNone(md.build_match(FakeCursor(), 5))


class HTTPTests(unittest.TestCase):
    def test_bad_id(self):
        with TestClient(app) as client, patch.object(records, "connect") as connect:
            self.assertEqual(client.get("/api/match/0").status_code, 422)
            connect.assert_not_called()

    def test_db_down_does_not_leak(self):
        with TestClient(app) as client, \
                patch.object(records, "connect", side_effect=RuntimeError("secret-dsn")):
            r = client.get("/api/match/90876")
            self.assertEqual(r.status_code, 503)
            self.assertNotIn("secret", r.text)

    def test_serves_from_store(self):
        with TestClient(app) as client, \
                patch.object(records, "read_cursor") as rc, \
                patch.object(md.match_context, "build_context", return_value=context_payload()):
            rc.return_value.__enter__.return_value = FakeCursor(row=stored_row())
            r = client.get("/api/match/90876")
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.json()["strength"], {"state": "slight_favourite", "favourite": "Pardubice", "underdog": "Zlin", "level": "slight_edge"})

if __name__ == "__main__":
    unittest.main()
