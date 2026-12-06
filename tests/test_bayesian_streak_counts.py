"""Regression coverage for season/context-scoped consecutive event counts."""

import unittest

import pandas as pd

from engine.eval.bayesian_streaks import (
    apply_streak_boost, compute_beliefs, longrun_centre, summarise_longrun)


class BayesianStreakCountTests(unittest.TestCase):
    def belief(self, flags, context="home"):
        history = pd.DataFrame({
            "team_id": [1] * len(flags),
            "team_name": ["Example FC"] * len(flags),
            "league": ["Example League"] * len(flags),
            "event_name": ["score_1goal"] * len(flags),
            "event_flag": flags,
        })
        rates = pd.DataFrame([{
            "league": "Example League", "event_name": "score_1goal",
            "base_rate": 0.6,
        }])
        return compute_beliefs(history, rates, context=context)[0]

    def test_full_trailing_run_beyond_ten_in_each_context(self):
        for context in ("home", "away", "all"):
            with self.subTest(context=context):
                belief = self.belief([1, 1, 0] + [1] * 12, context)
                self.assertEqual(belief.recent_streak, 12)
                self.assertEqual(belief.context, context)
                self.assertEqual(belief.k_matches, 14)
                self.assertEqual(belief.n_matches, 15)
                # D167: score_1goal prior strength 45 at the league base (no long-run history).
                self.assertEqual(belief.posterior, round((45 * 0.6 + 14) / 60, 4))

    def test_unbroken_season_run(self):
        self.assertEqual(self.belief([1] * 18).recent_streak, 18)

    def test_latest_miss_resets_run(self):
        self.assertEqual(self.belief([1] * 12 + [0]).recent_streak, 0)

    def test_short_and_exactly_ten_runs(self):
        for length in (1, 3, 10):
            with self.subTest(length=length):
                self.assertEqual(
                    self.belief([1, 0] + [1] * length).recent_streak, length)

    def test_longer_counts_do_not_increase_capped_boost(self):
        self.assertEqual(apply_streak_boost(0.8, 10), apply_streak_boost(0.8, 18))


if __name__ == "__main__":
    unittest.main()


class LongRunPriorTests(unittest.TestCase):
    """D167: prior centred on the team's long-run rate, per-event strength."""

    def history(self, event, flags):
        return pd.DataFrame({"team_id": [1] * len(flags), "team_name": ["Example FC"] * len(flags),
                             "league": ["Example League"] * len(flags), "event_name": [event] * len(flags),
                             "event_flag": flags})

    def rates(self, event, base):
        return pd.DataFrame([{"league": "Example League", "event_name": event, "base_rate": base}])

    def longrun(self, event, k, n):
        return pd.DataFrame([{"team_id": 1, "league": "Example League", "event_name": event,
                              "k_prev": k, "n_prev": n}])

    def test_wins_8_of_10_by_long_run_record(self):
        flags = [1] * 8 + [0] * 2
        avg = compute_beliefs(self.history("win", flags), self.rates("win", 0.4),
                              longrun=self.longrun("win", 15.2, 38))[0]
        strong = compute_beliefs(self.history("win", flags), self.rates("win", 0.4),
                                 longrun=self.longrun("win", 25, 38))[0]
        weak = compute_beliefs(self.history("win", flags), self.rates("win", 0.4),
                               longrun=self.longrun("win", 10, 38))[0]
        self.assertAlmostEqual(avg.prior_centre, 0.4, places=3)
        self.assertGreater(strong.posterior, avg.posterior)
        self.assertLess(weak.posterior, avg.posterior)
        centre = longrun_centre(0.4, 25, 38)
        self.assertEqual(strong.posterior, round((8 + 20 * centre) / (10 + 20), 4))
        self.assertEqual((strong.longrun_k, strong.longrun_n, strong.prior_strength), (25, 38, 20.0))

    def test_no_history_uses_league_base(self):
        b = compute_beliefs(self.history("BTTS", [1] * 10), self.rates("BTTS", 0.5))[0]
        self.assertEqual(b.prior_centre, 0.5)
        self.assertEqual(b.posterior, round((90 * 0.5 + 10) / 100, 4))   # BTTS: strength 90

    def test_explicit_strength_overrides_event_strength(self):
        b = compute_beliefs(self.history("BTTS", [1] * 10), self.rates("BTTS", 0.5), prior_strength=15)[0]
        self.assertEqual(b.posterior, round((7.5 + 10) / 25, 4))

    def test_summarise_longrun_keeps_latest_window(self):
        rows = pd.DataFrame({"team_id": 1, "league": "L", "event_name": "win",
                             "event_flag": [0] * 30 + [1] * 30,
                             "kickoff_utc": pd.date_range("2025-01-01", periods=60, freq="7D", tz="UTC"),
                             "fixture_id": range(60)})
        out = summarise_longrun(rows, "all").iloc[0]
        self.assertEqual((out.k_prev, out.n_prev), (30.0, 38))
        venue = summarise_longrun(rows, "home").iloc[0]
        self.assertEqual((venue.k_prev, venue.n_prev), (19.0, 19))
