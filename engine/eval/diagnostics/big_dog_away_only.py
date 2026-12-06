"""Big dog home edge: away-only demotion (D166) vs D137 and alternatives (2026-12-05).

Rule = (home bar, away bar) on the flat Elo gap (favourite - underdog):
  flat              250 / 250
  D137 +65 at 250   185 / 315   (home edge added to home favourites, taken off away ones)
  D166 away-only    250 / 315   (edge only demotes away favourites)
  +65 at 315        250 / 380
Top flight, walk-forward league trust gate per rule (>=30, Wilson90 >= 60%), production
flat Elo (rating_before_flat). Matches from 2026-10-19 on are reported separately: D137
went live that day, so they were unseen when it was chosen.

  ./scripts/export_elo_before.sh
  python -m engine.eval.diagnostics.big_dog_away_only
"""
import collections
import csv
import math
from datetime import datetime, timezone

Z = 1.645
LIVE = datetime(2026, 10, 19, tzinfo=timezone.utc)
RULES = {"flat": (250, 250), "D137 +65 at 250": (185, 315),
         "D166 away-only": (250, 315), "+65 at 315": (250, 380)}


def wilson_lo(k, n):
    if n == 0:
        return 0.0
    p = k / n
    d = 1 + Z * Z / n
    return (p + Z * Z / (2 * n) - Z * math.sqrt(p * (1 - p) / n + Z * Z / (4 * n * n))) / d


def load(path="data/elo_before.csv"):
    sides = collections.defaultdict(dict)
    for r in csv.DictReader(open(path)):
        sides[r["fixture_id"]]["home" if r["is_home"] in ("t", "true", "True", "1") else "away"] = r
    now = datetime.now(timezone.utc)
    out = []
    for s in sides.values():
        if "home" not in s or "away" not in s or s["home"]["goals_for"] == "":
            continue
        h, a = s["home"], s["away"]
        ko = datetime.fromisoformat(h["kickoff_utc"].replace("+00", "+00:00"))
        if ko >= now or h["tier"] != "1":
            continue
        out.append((ko, (h["league_name"], h["country"]),
                    float(h["rating_before_flat"]) - float(a["rating_before_flat"]),
                    int(h["goals_for"]), int(h["goals_against"])))
    return sorted(out)


def run(matches, home_bar, away_bar):
    rec = collections.defaultdict(lambda: [0, 0])
    picked = []
    for ko, league, flat, hg, ag in matches:
        home = flat > 0
        if abs(flat) <= (home_bar if home else away_bar):
            continue
        won = hg > ag if home else ag > hg
        k, n = rec[league]
        if n >= 30 and wilson_lo(k, n) >= 0.60:
            picked.append((ko, home, won, hg == ag))
        rec[league][0] += won
        rec[league][1] += 1
    return picked


def line(rows):
    if not rows:
        return "    0      n/a"
    n = len(rows)
    p = sum(r[2] for r in rows) / n
    return f"{n:5d} {p:6.1%} ±{1.96 * math.sqrt(p * (1 - p) / n):4.1%}"


def main():
    matches = load()
    print(f"{'rule':18s} {'before Oct 19':>20s} {'live (unseen)':>20s} {'home favs':>20s} {'away favs':>20s}  drew")
    for name, (hb, ab) in RULES.items():
        r = run(matches, hb, ab)
        before = [x for x in r if x[0] < LIVE]
        live = [x for x in r if x[0] >= LIVE]
        print(f"{name:18s} {line(before):>20s} {line(live):>20s} "
              f"{line([x for x in r if x[1]]):>20s} {line([x for x in r if not x[1]]):>20s}"
              f"  {sum(x[3] for x in r) / max(len(r), 1):.1%}")


if __name__ == "__main__":
    main()
