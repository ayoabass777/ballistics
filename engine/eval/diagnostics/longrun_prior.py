"""D167 Bayesian long-run prior: how much of a team's season gap is real (2026-12-05).

For every team-match since 2022-07 (league play, raw.engine_fixtures), before kickoff:
  k/n    team's season-to-date rate of the event (all venues)
  base   league season-to-date rate of the event
  prev   team's rate over its previous 38 matches before this season, same league only
The next-match outcome is compared with Beta forecasts toward the base and toward the
team's long-run rate (prev shrunk to base with 20 pseudo-matches) at several prior
strengths. The best strengths set EVENT_PRIOR_STRENGTH in bayesian_streaks.py
(results ~15-20, team goals 30-45, match goals 60-150). Carry-over of the season gap is
19-46%, ~70% when the long-run record strongly agrees and ~0-20% when it disagrees.

  ssh <staging> "docker exec ballistics-postgres-1 psql -U ballistics -d ballistics -c \"\\copy (
    select fixture_id, home_team_id, away_team_id, home_team_name, away_team_name,
           home_team_fulltime_goal hg, away_team_fulltime_goal ag, kickoff_utc, api_league_id
    from raw.engine_fixtures where fixture_status='FT' and home_team_fulltime_goal is not null
      and kickoff_utc >= '2021-07-01' and kickoff_utc < now()) to stdout with csv header\"" \
    > data/engine_fixtures.csv
  python -m engine.eval.diagnostics.longrun_prior data
"""
import sys

import numpy as np
import pandas as pd

S = sys.argv[1]
f = pd.read_csv(f"{S}/engine_fixtures.csv", parse_dates=["kickoff_utc"]).sort_values("kickoff_utc")

# league season id: a new season starts after a 45+ day break in the league's calendar
f["gap_days"] = f.groupby("api_league_id").kickoff_utc.diff().dt.days.fillna(999)
f["season_id"] = (f.gap_days > 45).groupby(f.api_league_id).cumsum()

rows = []
for side, gf, ga, tid in (("home", "hg", "ag", "home_team_id"), ("away", "ag", "hg", "away_team_id")):
    x = f[["fixture_id", "kickoff_utc", "api_league_id", "season_id"]].copy()
    x["team"] = f[tid]
    x["side"] = side
    x["gf"], x["ga"] = f[gf], f[ga]
    rows.append(x)
t = pd.concat(rows).sort_values(["kickoff_utc", "fixture_id"]).reset_index(drop=True)
tot = t.gf + t.ga
EVENTS = {
    "score_1goal": t.gf >= 1, "score_2goals": t.gf >= 2, "concede_1": t.ga >= 1,
    "clean_sheet": t.ga == 0, "win": t.gf > t.ga, "loss": t.gf < t.ga,
    "btts": (t.gf > 0) & (t.ga > 0), "over_2_5": tot > 2.5, "under_2_5": tot < 2.5,
    "over_1_5": tot > 1.5, "under_3_5": tot < 3.5,
}
out = []
for ev, y in EVENTS.items():
    d = t[["kickoff_utc", "fixture_id", "api_league_id", "season_id", "team", "side"]].copy()
    d["y"] = y.astype(float)
    g = d.groupby(["team", "api_league_id", "season_id"])
    d["k"] = g.y.cumsum() - d.y
    d["n"] = g.cumcount()
    # league season-to-date base: matches strictly before this fixture's kickoff
    lg = d.groupby(["api_league_id", "season_id", "kickoff_utc"]).y.agg(["sum", "count"]).groupby(level=[0, 1]).cumsum()
    lg = lg.groupby(level=[0, 1]).shift(1).fillna(0)
    d = d.join(lg.rename(columns={"sum": "lk", "count": "ln"}), on=["api_league_id", "season_id", "kickoff_utc"])
    # previous 38 matches before this season, same league only
    d = d.sort_values(["team", "kickoff_utc"])
    d["roll_k"] = d.groupby("team").y.transform(lambda s: s.shift(1).rolling(38, min_periods=1).sum())
    d["roll_n"] = d.groupby("team").y.transform(lambda s: s.shift(1).rolling(38, min_periods=1).count())
    d["prev_league"] = d.groupby("team").api_league_id.shift(1)
    first = d.groupby(["team", "api_league_id", "season_id"]).head(1)
    first = first.assign(prev_k=first.roll_k.where(first.prev_league == first.api_league_id, 0),
                         prev_n=first.roll_n.where(first.prev_league == first.api_league_id, 0).fillna(0))
    d = d.merge(first[["team", "api_league_id", "season_id", "prev_k", "prev_n"]],
                on=["team", "api_league_id", "season_id"], how="left")
    d["prev_k"] = d.prev_k.fillna(0)
    d["event"] = ev
    out.append(d)
d = pd.concat(out)
d = d[(d.kickoff_utc >= "2022-07-01") & (d.ln >= 40) & (d.n >= 6)].copy()
d["base"] = (d.lk / d.ln).clip(0.02, 0.98)
d["rate"] = d.k / d.n
d["gap"] = d.rate - d.base
# long-run centre: previous-season rate shrunk to the current base with 20 pseudo-matches
d["longrun"] = ((d.prev_k + 20 * d.base) / (d.prev_n + 20)).clip(0.02, 0.98)
d["lr_gap"] = d.longrun - d.base
d.to_pickle(f"{S}/persistence.pkl")
print(f"{len(d):,} team-match-event rows, {d.fixture_id.nunique():,} fixtures\n")


def ll(y, p):
    p = np.clip(p, 1e-4, 1 - 1e-4)
    return -np.mean(y * np.log(p) + (1 - y) * np.log(1 - p))


def forecast(df, m, centre):
    return (df.k + m * df[centre]) / (df.n + m)


MS = [5, 10, 15, 20, 30, 45, 60, 90, 150]
print("Optimal prior strength m (Beta prior, pseudo-matches) by event; engine uses 15 toward base")
print(f"{'event':13s} {'rows':>8s} {'m*base':>7s} {'m*long':>7s}   logloss: base   m=15 base   best base   best longrun")
for ev, g in d.groupby("event"):
    lb = {m: ll(g.y, forecast(g, m, "base")) for m in MS}
    lr = {m: ll(g.y, forecast(g, m, "longrun")) for m in MS}
    mb, ml = min(lb, key=lb.get), min(lr, key=lr.get)
    print(f"{ev:13s} {len(g):8,d} {mb:7d} {ml:7d}   {ll(g.y, g.base):.4f}   {lb[15]:.4f}     {lb[mb]:.4f}     {lr[ml]:.4f}")

print("\nHow much of the season gap carries into the next match (slope of outcome-base on gap)")
print("split by whether the team's long-run (previous season, same league) agrees with the gap")
d["agree"] = np.select(
    [d.prev_n < 20, np.sign(d.lr_gap) == np.sign(d.gap)],
    ["no history", "long-run agrees"], "long-run disagrees")
d["big_lr"] = (d.lr_gap.abs() >= 0.08) & (np.sign(d.lr_gap) == np.sign(d.gap)) & (d.prev_n >= 20)
for label, g in [("all", d)] + list(d.groupby("agree")) + [("long-run |gap| >= 8 pts, agrees", d[d.big_lr])]:
    for nb, gg in g.groupby(pd.cut(g.n, [5, 10, 20, 40]), observed=True):
        slope = np.polyfit(gg.gap, gg.y - gg.base, 1)[0]
        print(f"  {label:32s} n {str(nb):9s} rows {len(gg):8,d}  carry-over {slope:5.2f}")

print("\nTeams far from the norm this season (|gap| >= 20 pts, n >= 10): next-match hit vs forecasts")
big = d[(d.gap.abs() >= 0.20) & (d.n >= 10)].copy()
big["dir"] = np.where(big.gap > 0, "above", "below")
big["post15"] = forecast(big, 15, "base")
big["cls"] = np.select([big.prev_n < 20, big.lr_gap.abs() >= 0.08], ["no history", "exceptional long-run"], "average long-run")
big["cls"] = np.where((big.cls == "exceptional long-run") & (np.sign(big.lr_gap) != np.sign(big.gap)), "long-run opposite", big.cls)
print(big.groupby(["dir", "cls"]).agg(rows=("y", "size"), season_rate=("rate", "mean"), engine_m15=("post15", "mean"),
      longrun=("longrun", "mean"), base=("base", "mean"), actual=("y", "mean")).round(3).to_string())
