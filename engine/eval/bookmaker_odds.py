"""Bookmaker prices next to our chances, to test whether the engine beats the market (D170).

Every daily run, after consensus:
  raw.engine_market_chances — our consensus chance per (run, fixture, market),
                              computed from that run's export (D168 market_consensus)
  raw.bookmaker_odds        — each bookmaker's price and fair (de-margined) chance
                              for the same markets, from API-Football /odds

Fair chances: two-way markets (Over/Under at one line, BTTS, team totals) are
normalised within the pair; Match Winner across its three outcomes; Double
Chance from the fair Match Winner (home or draw = home + draw); Goals 1-4 from
Exact Goals Number (it has no single price, so its odds are null).

SportyBet blocks the server, so the benchmark is the market, Pinnacle first:
if we can't beat Pinnacle or Bet365 we won't beat SportyBet either.

    python -m engine.eval.bookmaker_odds capture --run-ds 2026-12-06
    python -m engine.eval.bookmaker_odds report
"""
from __future__ import annotations

import argparse
import json
import os
import statistics
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from psycopg2.extras import Json, execute_values

from engine.eval.db import get_conn

API_URL = os.getenv("API_URL") or "https://v3.football.api-sports.io"
DAYS_AHEAD = 3            # fixtures kicking off within this many days get prices
REQUEST_PAUSE = 0.25      # Pro plan allows 300 requests a minute
PINNACLE, BET365 = 4, 8

MATCH_WINNER, GOALS_OU, BTTS, DOUBLE_CHANCE, HOME_TOTAL, AWAY_TOTAL, EXACT_GOALS = 1, 5, 8, 12, 16, 17, 38
MATCH_LINES = {("Over", "1.5"), ("Over", "2.5"), ("Over", "3.5"), ("Under", "2.5"), ("Under", "3.5"), ("Under", "4.5")}
TEAM_LINES = {"0.5", "1.5"}

DDL = """
CREATE TABLE IF NOT EXISTS raw.engine_market_chances (
    run_ds      date        NOT NULL,
    fixture_id  bigint      NOT NULL,
    market      text        NOT NULL,
    home        text        NOT NULL,
    away        text        NOT NULL,
    kickoff_utc timestamptz,
    probability numeric     NOT NULL,
    n_models    int         NOT NULL,
    models      jsonb       NOT NULL,
    league_rate numeric,
    scored      boolean     NOT NULL,
    written_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_ds, fixture_id, market)
);
CREATE TABLE IF NOT EXISTS raw.bookmaker_odds (
    run_ds          date        NOT NULL,
    fixture_id      bigint      NOT NULL,
    api_fixture_id  bigint      NOT NULL,
    market          text        NOT NULL,
    bookmaker_id    int         NOT NULL,
    bookmaker       text        NOT NULL,
    odds            numeric,
    fair_prob       numeric     NOT NULL,
    book_updated_at timestamptz,
    fetched_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_ds, fixture_id, market, bookmaker_id)
);
CREATE INDEX IF NOT EXISTS bookmaker_odds_fixture_idx ON raw.bookmaker_odds (fixture_id, market);
"""


# ── fair chances from one bookmaker's bets ──────────────────────────────────

def _f(x) -> float | None:
    try:
        v = float(x)
        return v if v > 1.0 else None
    except (TypeError, ValueError):
        return None


def _pair(values: dict, a: str, b: str) -> tuple[float, float] | None:
    oa, ob = _f(values.get(a)), _f(values.get(b))
    if not oa or not ob:
        return None
    s = 1 / oa + 1 / ob
    return oa, (1 / oa) / s


def fair_markets(bets: list[dict], home: str, away: str) -> dict[str, tuple[float | None, float]]:
    """{our market name: (bookmaker odds or None, fair chance)} for one bookmaker."""
    by_id = {b.get("id"): {str(v.get("value")): v.get("odd") for v in b.get("values") or []} for b in bets}
    out: dict[str, tuple[float | None, float]] = {}
    mw = by_id.get(MATCH_WINNER) or {}
    oh, od, oa = _f(mw.get("Home")), _f(mw.get("Draw")), _f(mw.get("Away"))
    fair_1x2 = None
    if oh and od and oa:
        s = 1 / oh + 1 / od + 1 / oa
        fair_1x2 = (1 / oh / s, 1 / od / s, 1 / oa / s)
        out[f"{home} Win"] = (oh, fair_1x2[0])
        out[f"{away} Win"] = (oa, fair_1x2[2])
    dc = by_id.get(DOUBLE_CHANCE) or {}
    if fair_1x2:
        out[f"{home} Double Chance"] = (_f(dc.get("Home/Draw")), fair_1x2[0] + fair_1x2[1])
        out[f"{away} Double Chance"] = (_f(dc.get("Draw/Away")), fair_1x2[1] + fair_1x2[2])
    ou = by_id.get(GOALS_OU) or {}
    for kind, line in MATCH_LINES:
        p = _pair(ou, f"Over {line}", f"Under {line}")
        if p:
            o_over, f_over = p
            if kind == "Over":
                out[f"Match Over {line}"] = (o_over, f_over)
            else:
                out[f"Match Under {line}"] = (_f(ou.get(f"Under {line}")), 1 - f_over)
    for bet, team in ((HOME_TOTAL, home), (AWAY_TOTAL, away)):
        tt = by_id.get(bet) or {}
        for line in TEAM_LINES:
            p = _pair(tt, f"Over {line}", f"Under {line}")
            if p:
                out[f"{team} Over {line}"] = p
    bt = _pair(by_id.get(BTTS) or {}, "Yes", "No")
    if bt:
        out["BTTS Yes"] = bt
    ex = by_id.get(EXACT_GOALS) or {}
    implied = {k: 1 / o for k, v in ex.items() if (o := _f(v))}
    if all(str(k) in implied for k in range(0, 5)) and len(implied) >= 6:
        s = sum(implied.values())
        out["Match Goals 1-4"] = (None, sum(implied[str(k)] for k in range(1, 5)) / s)
    return out


# ── API-Football ────────────────────────────────────────────────────────────

def _get(path: str, params: dict) -> dict:
    key = os.environ["API_KEY"]
    url = API_URL.rstrip("/") + path + "?" + urllib.parse.urlencode(params)
    req = urllib.request.Request(url, headers={"x-apisports-key": key})
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.load(r)


def fetch_odds(days: list[date], get=_get) -> dict[int, dict]:
    """{api_fixture_id: odds entry} for every fixture with pre-match odds on these UTC dates."""
    out: dict[int, dict] = {}
    for day in days:
        page, total = 1, 1
        while page <= total:
            data = get("/odds", {"date": day.isoformat(), "page": page})
            if data.get("errors"):
                raise RuntimeError(f"API-Football /odds {day} page {page}: {data['errors']}")
            total = (data.get("paging") or {}).get("total") or 1
            for entry in data.get("response") or []:
                out[int(entry["fixture"]["id"])] = entry
            page += 1
            time.sleep(REQUEST_PAUSE)
    return out


# ── capture ─────────────────────────────────────────────────────────────────

def chance_rows(analysis: list[dict], rates: dict, now: datetime) -> list[dict]:
    """Our consensus chance for every market of every fixture still to kick off."""
    from engine.eval.consensus_slips import market_consensus
    rows = []
    end = now + timedelta(days=DAYS_AHEAD)
    for f in analysis:
        try:
            ko = datetime.fromisoformat(str(f.get("kickoff")).replace("Z", "+00:00"))
        except ValueError:
            continue
        if ko.tzinfo is None:
            ko = ko.replace(tzinfo=timezone.utc)
        if not now < ko <= end:
            continue
        for market, c in market_consensus(f, rates).items():
            rows.append({"fixture_id": int(f["fixture_id"]), "market": market, "kickoff_utc": ko,
                         "home": f.get("home"), "away": f.get("away"),
                         "probability": c["probability"], "n_models": c["n_models"],
                         "models": c["models"], "league_rate": c["league_rate"], "scored": c["scored"]})
    return rows


def odds_rows(chances: list[dict], api_ids: dict[int, int], odds: dict[int, dict]) -> list[dict]:
    """Bookmaker prices for the markets we priced, per bookmaker."""
    wanted = defaultdict(set)
    names = {}
    for c in chances:
        wanted[c["fixture_id"]].add(c["market"])
        names[c["fixture_id"]] = (c["home"], c["away"])
    rows = []
    for fid, markets in wanted.items():
        entry = odds.get(api_ids.get(fid, -1))
        if not entry:
            continue
        home, away = names[fid]
        for b in entry.get("bookmakers") or []:
            for market, (o, p) in fair_markets(b.get("bets") or [], home, away).items():
                if market in markets:
                    rows.append({"fixture_id": fid, "api_fixture_id": api_ids[fid], "market": market,
                                 "bookmaker_id": int(b["id"]), "bookmaker": b.get("name") or "",
                                 "odds": o, "fair_prob": round(p, 4), "book_updated_at": entry.get("update")})
    return rows


def capture(run_ds: str, export_dir: Path | None = None, now: datetime | None = None, get=_get) -> dict:
    from engine.eval.consensus_slips import _load_league_event_rates
    now = now or datetime.now(timezone.utc)
    path = (export_dir or Path(__file__).parent) / f"consensus_slips_{run_ds}.json"
    analysis = json.load(open(path))["fixture_analysis"]
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            cur.execute(DDL)
        rates = _load_league_event_rates(conn)
        chances = chance_rows(analysis, rates, now)
        ids = sorted({c["fixture_id"] for c in chances})
        with conn.cursor() as cur:
            cur.execute("SELECT fixture_id, api_fixture_id FROM raw.fact_fixtures WHERE fixture_id = ANY(%s)", (ids,))
            api_ids = {int(a): int(b) for a, b in cur.fetchall() if b is not None}
        days = sorted({c["kickoff_utc"].date() for c in chances})
        odds = fetch_odds(days, get) if days else {}
        prices = odds_rows(chances, api_ids, odds)
        with conn, conn.cursor() as cur:
            cur.execute("DELETE FROM raw.engine_market_chances WHERE run_ds = %s", (run_ds,))
            cur.execute("DELETE FROM raw.bookmaker_odds WHERE run_ds = %s", (run_ds,))
            execute_values(cur, """INSERT INTO raw.engine_market_chances
                (run_ds, fixture_id, market, home, away, kickoff_utc, probability, n_models, models, league_rate, scored)
                VALUES %s""", [(run_ds, c["fixture_id"], c["market"], c["home"], c["away"], c["kickoff_utc"], c["probability"],
                                c["n_models"], Json(c["models"]), c["league_rate"], c["scored"]) for c in chances])
            execute_values(cur, """INSERT INTO raw.bookmaker_odds
                (run_ds, fixture_id, api_fixture_id, market, bookmaker_id, bookmaker, odds, fair_prob, book_updated_at)
                VALUES %s""", [(run_ds, r["fixture_id"], r["api_fixture_id"], r["market"], r["bookmaker_id"],
                                r["bookmaker"], r["odds"], r["fair_prob"], r["book_updated_at"]) for r in prices])
    finally:
        conn.close()
    summary = {"run_ds": run_ds, "fixtures": len(ids), "chances": len(chances), "days": [d.isoformat() for d in days],
               "fixtures_with_odds": len({r["fixture_id"] for r in prices}), "prices": len(prices)}
    print(json.dumps(summary))
    return summary


# ── grading ─────────────────────────────────────────────────────────────────

def outcome(market: str, home: str, away: str, hg: int, ag: int) -> bool | None:
    tot = hg + ag
    if market == "Match Goals 1-4":
        return 1 <= tot <= 4
    if market == "BTTS Yes":
        return hg > 0 and ag > 0
    # longest label first, so "Inter Miami Win" is not read as "Inter" + "Miami Win"
    sides = sorted(((home, hg, ag), (away, ag, hg)), key=lambda t: -len(t[0]))
    for label, g, o in (("Match", tot, None), *sides):
        if market.startswith(label + " "):
            rest = market[len(label) + 1:]
            if rest == "Win":
                return g > o
            if rest == "Double Chance":
                return g >= o
            kind, line = rest.split()
            return g > float(line) if kind == "Over" else g < float(line)
    return None


REPORT_SQL = """
WITH paired AS (   -- our last run before kickoff that also has bookmaker prices
  SELECT c.fixture_id, c.market, max(c.run_ds) AS run_ds
  FROM raw.engine_market_chances c
  JOIN raw.bookmaker_odds o USING (run_ds, fixture_id, market)
  GROUP BY 1, 2
)
SELECT ch.fixture_id, ch.market, ch.probability, ch.n_models, ch.scored,
       ch.home, ch.away,
       f.home_team_fulltime_goal AS hg, f.away_team_fulltime_goal AS ag,
       json_agg(json_build_object('id', od.bookmaker_id, 'odds', od.odds, 'p', od.fair_prob)) AS books
FROM paired p
JOIN raw.engine_market_chances ch USING (run_ds, fixture_id, market)
JOIN raw.bookmaker_odds od USING (run_ds, fixture_id, market)
JOIN raw.fact_fixtures f ON f.fixture_id = ch.fixture_id AND f.is_played
GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9
"""


def graded(rows) -> list[dict]:
    out = []
    for fid, market, prob, n_models, scored, home, away, hg, ag, books in rows:
        if hg is None or ag is None:
            continue
        hit = outcome(market, home, away, int(hg), int(ag))
        if hit is None:
            continue
        pin = next((b for b in books if b["id"] == PINNACLE), None)
        market_p = float(pin["p"]) if pin else statistics.median(float(b["p"]) for b in books)
        priced = [float(b["odds"]) for b in books if b["odds"] is not None]
        b365 = next((float(b["odds"]) for b in books if b["id"] == BET365 and b["odds"] is not None), None)
        out.append({"fixture_id": fid, "market": market, "ours": float(prob), "market_p": market_p,
                    "benchmark": "pinnacle" if pin else "median", "n_models": n_models, "scored": scored,
                    "best_odds": max(priced) if priced else None, "bet365_odds": b365, "hit": float(hit)})
    return out


def report(rows: list[dict]) -> str:
    if not rows:
        return "No graded markets yet."
    bands = ((-1, -0.02, "ours lower"), (-0.02, 0.02, "about equal"), (0.02, 0.05, "+2 to +5"),
             (0.05, 0.10, "+5 to +10"), (0.10, 1, "+10 or more"))
    lines = [f"{len(rows):,} graded markets, {len({r['fixture_id'] for r in rows}):,} fixtures",
             "Brier (lower is better): ours {:.4f}, market {:.4f}".format(
                 sum((r["ours"] - r["hit"]) ** 2 for r in rows) / len(rows),
                 sum((r["market_p"] - r["hit"]) ** 2 for r in rows) / len(rows)),
             "",
             f"{'ours - market':14s} {'n':>6s} {'ours':>6s} {'market':>7s} {'hit':>6s} {'ROI best':>9s} {'ROI B365':>9s}"]
    for lo, hi, label in bands:
        g = [r for r in rows if r["ours"] >= 0.70 and lo <= r["ours"] - r["market_p"] < hi]
        if not g:
            continue
        def roi(key):
            p = [r for r in g if r[key]]
            return sum(r["hit"] * r[key] - 1 for r in p) / len(p) if p else float("nan")
        lines.append(f"{label:14s} {len(g):6d} {sum(r['ours'] for r in g) / len(g):6.1%} "
                     f"{sum(r['market_p'] for r in g) / len(g):7.1%} {sum(r['hit'] for r in g) / len(g):6.1%} "
                     f"{roi('best_odds'):+9.1%} {roi('bet365_odds'):+9.1%}")
    lines.append("(rows: our chance 70%+; ROI is a flat 1-unit stake at that bookmaker's price)")
    return "\n".join(lines)


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("capture")
    c.add_argument("--run-ds", required=True)
    sub.add_parser("report")
    args = ap.parse_args(argv)
    if args.cmd == "capture":
        capture(args.run_ds)
    else:
        conn = get_conn()
        try:
            with conn.cursor() as cur:
                cur.execute(REPORT_SQL)
                print(report(graded(cur.fetchall())))
        finally:
            conn.close()


if __name__ == "__main__":
    main()
