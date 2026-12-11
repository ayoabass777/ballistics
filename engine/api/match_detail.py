"""Full match page payload: GET /api/match/{fixture_id} (match-detail-contract.md).

Two sources, each with its own date on the page (D69):
  * Context (standings position, table, H2H, crests) -- live database snapshot
    via engine.api.match_context, dated by ``standings_updated_at``.
  * Strength, Team patterns, Goals and the Context form rows -- page-ready
    sections the export writes to ``raw.match_analysis`` for each run
    (engine/eval/match_store.py). Only the latest *complete* run in
    ``raw.engine_runs`` is read, dated by ``run_ds`` and ``run_finished_at``.

A fixture that is not in the latest run still returns its Context; the
engine sections are null. The section builders below run at export time.

Nothing here exposes engine internals (D61, D115): no rating gaps, posteriors,
calibration values, shrunk rates or Big dog counts reach the payload.

CLI: FORECAST_API_DSN=... python -m engine.api.match_detail 90876
"""
from __future__ import annotations

import json
import os
import re
import sys
import threading
from pathlib import Path

from engine.api import data_quality, match_context

EXPORT_GLOB = re.compile(r"^consensus_slips_(\d{4}-\d{2}-\d{2})\.json$")
DEFAULT_EXPORT_DIR = Path(__file__).resolve().parents[1] / "eval"
GOALS_MAX = 3
NO_COMPARISON = {"too_few_matches", "unavailable", None}
# Provider statuses that keep the stored pre-kickoff forecast: not started,
# in play (D152: the last pre-kickoff forecast stays after kickoff) and finished.
# Anything else (postponed, cancelled, abandoned, suspended, interrupted,
# awarded) hides it.
FORECAST_STATUSES = {"NS", "1H", "HT", "2H", "ET", "BT", "P", "LIVE", "FT", "AET", "PEN"}

_cache: dict = {"key": None, "export": None}
_lock = threading.Lock()


# ---------------------------------------------------------------------------
# Export loading (export time and backfill only; the API reads the database)
# ---------------------------------------------------------------------------

def export_dir() -> Path:
    return Path(os.getenv("ENGINE_EXPORT_DIR") or DEFAULT_EXPORT_DIR)


def latest_export_path(directory: Path | None = None) -> Path | None:
    directory = directory or export_dir()
    if not directory.is_dir():
        return None
    runs = sorted((m.group(1), p) for p in directory.iterdir()
                  if (m := EXPORT_GLOB.match(p.name)))
    return runs[-1][1] if runs else None


def index_export(raw: dict) -> dict:
    """Keep only what the match page needs, keyed for lookup."""
    group = raw.get("elo_gap_group") or {}
    big_dog = {int(x["fixture_id"]): x for x in raw.get("elo_gap_shortlist") or []}
    # Discover uses the full qualifying pool; the published shortlist is capped.
    # Preserve its visible Big dog labels on the corresponding Match pages.
    for fixture in raw.get("fixture_analysis") or []:
        pick = (fixture.get("discover_sections") or {}).get("strength") or {}
        favourite = pick.get("big_dog")
        if favourite in (fixture.get("home"), fixture.get("away")):
            big_dog[int(fixture["fixture_id"])] = {
                "favourite": favourite,
                "underdog": fixture["away"] if favourite == fixture["home"] else fixture["home"],
            }
    return {
        "run_ds": raw.get("run_ds"),
        "fixtures": {int(f["fixture_id"]): f for f in raw.get("fixture_analysis") or []},
        "big_dog": big_dog,
        "big_dog_leagues": {(r.get("league"), r.get("country")): r
                            for r in group.get("big_dog_leagues") or []},
        "gap_min": group.get("gap_min", 250),
        # D137: Big dog gaps are venue-adjusted; exports before it have no edge.
        "home_edge": (raw.get("thresholds") or {}).get("big_dog_home_edge", 0),
        # D166: the edge only demotes away favourites; D137 exports (no mode) used both sides.
        "edge_mode": (raw.get("thresholds") or {}).get("big_dog_edge_mode", "both"),
    }


def load_export(path: Path | None = None) -> dict | None:
    """Latest export, re-read only when the file or its mtime changes."""
    path = path or latest_export_path()
    if path is None:
        return None
    key = (str(path), path.stat().st_mtime)
    with _lock:
        if _cache["key"] != key:
            with open(path, encoding="utf-8") as fh:
                _cache["export"] = index_export(json.load(fh))
            _cache["key"] = key
        return _cache["export"]


# ---------------------------------------------------------------------------
# Sections
# ---------------------------------------------------------------------------

def form_rows(strength: dict | None) -> dict | None:
    """Context comparison rows: rates and ranks only (no *_shrunk / *_pct)."""
    if not strength:
        return None
    keep = ("attack_rate", "defense_rate", "attack_rank", "defense_rank", "league_size")
    out = {}
    for team in ("home_team", "away_team"):
        views = strength.get(team) or {}
        out[team] = {view: ({k: views[view].get(k) for k in keep} if views.get(view) else None)
                     for view in ("overall", "home", "away")}
    return out


SLIGHT_EDGE_MAX_GAP = 175   # D138, mirrors engine.eval.consensus_slips


def _tier_context(f: dict) -> dict | None:
    """D138: league tiers as plain labels, never with numbers of their own."""
    t = f.get("tiers") or {}
    return {"home": t["home"], "away": t["away"]} if t.get("home") and t.get("away") else None


def strength_section(f: dict, export: dict) -> dict | None:
    """Strength state plus tier context (D138). Never counts or rating gaps (D61)."""
    out = _strength_state(f, export)
    if out is not None:
        tiers = _tier_context(f)
        if tiers:
            out["tiers"] = tiers
    return out


def _slight(favourite: str, f: dict, gap: float, export: dict) -> dict:
    """D138: slight favourite split by venue-adjusted gap; a label, no rates."""
    return {"state": "slight_favourite", "favourite": favourite,
            "underdog": f.get("away") if favourite == f.get("home") else f.get("home"),
            "level": "slight_edge" if gap <= SLIGHT_EDGE_MAX_GAP else "favourite"}


def _strength_state(f: dict, export: dict) -> dict | None:
    mm = f.get("mismatch") or []
    if not mm:
        # The engine writes rating rows only for gaps >= 100, so no rows with
        # team data means the sides are close; no team data at all hides the card.
        return {"state": "close"} if f.get("strength") else None
    shortlisted = export["big_dog"].get(int(f["fixture_id"]))
    if shortlisted:
        return {"state": "big_dog", "favourite": shortlisted.get("favourite"),
                "underdog": shortlisted.get("underdog")}
    gap = mm[0].get("gap")
    if gap is None:
        return None
    gap = abs(gap)
    if gap <= 100:
        return {"state": "close"}
    # Favourite = the side named in any rating row (match-level rows name nobody).
    favourite = next((team for m in mm for team in (f.get("home"), f.get("away"))
                      if team and str(m.get("market", "")).startswith(f"{team} ")), None)
    edge = export.get("home_edge", 0)
    if favourite is not None:   # D137/D166: the Big dog line uses the venue-adjusted gap
        if favourite != f.get("home"):
            gap = gap - edge
        elif export.get("edge_mode", "both") == "both":
            gap = gap + edge
    if gap <= export["gap_min"]:
        if favourite is None:
            return None
        return _slight(favourite, f, gap, export)

    league = export["big_dog_leagues"].get((f.get("league"), f.get("country"))) or {}
    reason = league.get("reason") or ""
    if "tier" in reason:
        why = "top_flight_only"
    elif reason.startswith("<"):
        why = "not_enough_matches"
    else:
        why = "unpredictable"
    if favourite is not None:
        return {**_slight(favourite, f, gap, export), "reason": why}
    return {"state": "no_label", "reason": why}


def goals_section(f: dict) -> dict | None:
    rows = [r for r in f.get("dixon_coles") or []
            if not str(r.get("market", "")).endswith(" Win")]       # D80
    if not rows:
        return None                                     # hide Goals card
    rows = sorted(rows, key=lambda r: r.get("probability") or 0, reverse=True)[:GOALS_MAX]
    out = []
    for r in rows:
        comparable = r.get("league_comparison") not in NO_COMPARISON
        out.append({
            "market": r.get("market"),
            "probability": round(float(r["probability"]), 2),
            "league_rate": round(r["league_rate"], 2) if comparable and r.get("league_rate") is not None else None,
            "league_rate_context": r.get("league_rate_context") if comparable else None,
            "league_comparison": r.get("league_comparison"),
        })
    return {"rows": out,
            "nothing_stands_out": all(r["league_comparison"] == "typical" for r in out)}


def patterns_section(f: dict) -> dict | None:
    rows = f.get("bayesian") or []
    if not rows:
        return f.get("patterns")
    # Apply current selection rules to stored engine rows, including snapshots
    # whose precomputed patterns were written before an event rule changed.
    from engine.eval.team_patterns import select_patterns
    return select_patterns(rows)


def discover_section(f: dict) -> dict | None:
    """Which Discover list put this fixture there, for entry highlighting only."""
    p = f.get("discover_pick") or {}
    if not p.get("list"):
        return None
    return {"list": p["list"], "team": p.get("team"), "event": p.get("event")}


def _discover_entry(sections: dict, variant: str) -> dict | None:
    """`discover` for this reader: the engine's public pick, or for the
    consensus variant its own standout."""
    if variant == "default":
        return sections.get("discover")
    p = (discovery_for(sections, variant) or {}).get("standout") or {}
    return {"list": p["list"], "team": p.get("team"), "event": p.get("event")} if p.get("list") else None


# ---------------------------------------------------------------------------
# Payload
# ---------------------------------------------------------------------------

def engine_sections(f: dict, export: dict) -> dict:
    """Page-ready engine sections for one fixture (written per run)."""
    return {
        "strength": strength_section(f, export),
        "patterns": patterns_section(f),
        "goals": goals_section(f),
        "form": form_rows(f.get("strength")),
        "discover": discover_section(f),
    }


# The fixture's most recent complete run, not just the latest run: runs cover
# not-started fixtures only, so once a match kicks off the page keeps its last
# pre-kickoff forecast (D152). Without any run for the fixture, the latest run
# is still returned (payload NULL) so the page knows the store exists.
SECTIONS_SQL = """
WITH latest AS (
    SELECT run_ds FROM raw.engine_runs
    WHERE status = 'complete' ORDER BY run_ds DESC LIMIT 1),
hit AS (
    SELECT m.run_ds, m.payload
    FROM raw.match_analysis m
    JOIN raw.engine_runs r ON r.run_ds = m.run_ds AND r.status = 'complete'
    WHERE m.fixture_id = %(fixture_id)s
    ORDER BY m.run_ds DESC LIMIT 1)
SELECT r.run_ds,
       COALESCE(r.generated_at, r.finished_at) AS finished_at,  -- engine build time
       h.payload,
       h.run_ds = l.run_ds AS from_latest_run
FROM latest l
LEFT JOIN hit h ON true
JOIN raw.engine_runs r ON r.run_ds = COALESCE(h.run_ds, l.run_ds)
"""


def read_engine_sections(cur, fixture_id: int) -> tuple[dict | None, dict | None]:
    """(run info, sections) from the fixture's most recent complete run; Nones if absent."""
    cur.execute("SELECT to_regclass('raw.engine_runs') IS NOT NULL AS ready")
    if not cur.fetchone()["ready"]:
        return None, None                       # store not created yet
    cur.execute(SECTIONS_SQL, {"fixture_id": fixture_id})
    row = cur.fetchone()
    if row is None:
        return None, None                       # no complete run yet
    run = {"run_ds": row["run_ds"], "finished_at": row["finished_at"],
           "from_latest_run": row.get("from_latest_run")}
    return run, row["payload"]


def discovery_for(sections, variant="default"):
    """The Discover snapshot this reader sees (D168: owners get consensus)."""
    from engine.api.discover import VARIANTS
    return sections.get(VARIANTS[variant]) or sections.get("discovery")


def patterns_for(sections, variant="default"):
    """Team patterns this reader sees: owners get the consensus ranking (D171)
    when the run stored one, else the public selection."""
    if variant == "consensus" and sections.get("patterns_consensus"):
        return sections["patterns_consensus"]
    return sections.get("patterns")


def goals_for(sections, variant="default"):
    """Goals outlook this reader sees: owners get consensus chances (D172)
    when the run stored them, else the public Dixon-Coles rows."""
    if variant == "consensus" and sections.get("goals_consensus"):
        return sections["goals_consensus"]
    return sections.get("goals")


def retain_matches_pattern(sections, variant="default"):
    """Preserve one selected historical highlight, without broadening eligibility."""
    from copy import deepcopy
    from engine.api.discover import leading_pick
    from engine.eval.team_patterns import label
    data = discovery_for(sections, variant)
    pick = leading_pick(data)
    if not pick or pick.get("list") != "patterns":
        return patterns_for(sections, variant)
    fixture = (data or {}).get("fixture") or {}
    team, event, context = (pick.get(k) for k in ("team", "event", "context"))
    k, n = pick.get("k"), pick.get("n")
    if (not event or context not in ("home", "away", "all")
            or not isinstance(k, (int, float)) or not isinstance(n, (int, float))
            or not 0 <= k <= n or n <= 0 or team not in (fixture.get("home"), fixture.get("away"))):
        return patterns_for(sections, variant)
    side = "home" if team == fixture.get("home") else "away"
    view_key = "all" if context == "all" else "venue"
    patterns = deepcopy(patterns_for(sections, variant)) or {"default_view": view_key, "all": None, "venue": None}
    view = patterns.get(view_key) or {key: [] for key in ("top_results", "top_attack_defence", "also", "see_all")}
    patterns[view_key] = view
    patterns["default_view"] = view_key
    match = lambda r: (r.get("team"), r.get("event"), r.get("context")) == (team, event, context)
    if any(match(r) for key in ("top_results", "top_attack_defence", "also") for r in view[key]):
        return patterns
    existing = next((r for r in view["see_all"] if match(r)), None)
    view["see_all"] = [r for r in view["see_all"] if not match(r)]
    view["also"].insert(0, existing or {
        "team": team, "side": side, "event": event, "label": label(event),
        "context": context, "k": k, "n": n, "rate": k / n,
        "league_rate": None, "league_comparison": None, "streak": None,
    })
    return patterns


def build_match_core(cur, fixture_id: int, variant: str = "default") -> dict | None:
    """The match page without data-quality annotations (see build_match)."""
    ctx = match_context.build_context(cur, fixture_id)
    if ctx is None:
        return None
    run, sec = read_engine_sections(cur, fixture_id)
    sec = sec or {}
    fixture = dict(ctx["fixture"])
    # A saved pre-match snapshot must not remain an active prediction after
    # the provider postpones, cancels or otherwise suspends the fixture.
    if fixture.get("fixture_status") is not None and fixture["fixture_status"] not in FORECAST_STATUSES:
        sec = {}
    fixture["run_ds"] = match_context._iso(run["run_ds"]) if run and sec else None
    fixture["run_finished_at"] = match_context._iso(run["finished_at"]) if run and sec else None
    # False: an earlier run's forecast (normally the last one before kickoff).
    fixture["forecast_from_latest_run"] = bool(run.get("from_latest_run")) if run and sec else None
    fixture["standings_updated_at"] = ctx["standings_updated_at"]
    context = {k: v for k, v in ctx.items() if k not in ("fixture", "standings_updated_at")}
    context["form"] = sec.get("form")
    return {
        "fixture": fixture,
        "context": context,
        "strength": sec.get("strength"),
        "patterns": retain_matches_pattern(sec, variant),
        "goals": goals_for(sec, variant),
        "discover": _discover_entry(sec, variant),
    }


# Data decorators (engine/api/data_quality.py, D148): each adds one kind of
# issue to payload["data_quality"] without the builder knowing about it.
MATCH_PAGE = data_quality.decorate(
    data_quality.Component(lambda cur, fixture_id, variant="default":
                           build_match_core(cur, fixture_id, variant)),
    data_quality.StandingsQuality, data_quality.Freshness, data_quality.FixtureRowsQuality)


def build_match(cur, fixture_id: int, variant: str = "default") -> dict | None:
    """Full match page payload, with its `data_quality` block."""
    from engine.api.discover import VARIANTS
    if variant not in VARIANTS:
        raise ValueError("Unknown variant")
    return MATCH_PAGE.build(cur, fixture_id=fixture_id, variant=variant)


def main(argv):
    from engine.api.forecast_records import read_cursor
    fixture_id = int(argv[1])
    with read_cursor() as cur:
        payload = build_match(cur, fixture_id)
    if payload is None:
        print(f"fixture {fixture_id} not found", file=sys.stderr)
        return 1
    print(json.dumps(payload, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
