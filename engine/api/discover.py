"""Discover lists from the latest atomic engine snapshot; no scoring on read."""
import json
import threading
import time as clock
from collections import OrderedDict
from datetime import date, datetime, time, timedelta, timezone
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
from engine.api.crests import crest_url

KINDS = ('strength', 'goals', 'patterns')
# D168: "consensus" is served to owner accounts only; the frontend decides who
# gets it (lib/server/owner.ts) and everyone else gets "default".
VARIANTS = {'default': 'discovery', 'consensus': 'discovery_consensus'}
PICK_FIELDS = ('list', 'favourite', 'underdog', 'team', 'event', 'context', 'k', 'n', 'market', 'probability', 'big_dog', 'source')


def snapshot(f, suffix=''):
    # Scores remain server-side. Preserve the engine's eligibility and tie choices.
    def pick(p):
        return {k: p.get(k) for k in (*PICK_FIELDS, 'score')} if p else None
    fixture = {k: f.get(k) for k in ('fixture_id', 'home', 'away', 'league_id', 'league', 'country', 'kickoff')}
    if fixture.get('kickoff'):
        fixture['kickoff'] = datetime.fromisoformat(str(fixture['kickoff']).replace('Z', '+00:00')).isoformat()
    out = {
        'fixture': fixture,
        'standout': pick(f.get('discover_pick' + suffix)),
        'sections': {k: pick(v) for k, v in (f.get('discover_sections' + suffix) or {}).items() if k in KINDS},
    }
    if 'match_pick' + suffix in f:      # D169: the engine chose the Matches pick
        out['preview'] = pick(f['match_pick' + suffix])
    return out


def _scored(p):
    return bool(p) and isinstance(p.get('score'), (int, float))


def leading_pick(data, top_goal=None):
    """The shared Matches highlight. D169 snapshots carry the engine's own
    likelihood-first pick (`preview`, possibly None) and it is used as is.
    Older snapshots: the stronger Strength or Goals finding,
    else the match's top Goals outlook row (``payload.goals.rows[0]``), else
    its pattern. Matches leads with the outlook, not patterns. Ties retain
    section order."""
    if 'preview' in (data or {}):
        return data['preview']
    sections = (data or {}).get('sections') or {}
    candidates = [sections[k] for k in ('strength', 'goals') if _scored(sections.get(k))]
    best = max(candidates, key=lambda p: p['score'], default=None)
    if best:
        return best
    if top_goal and top_goal.get('market') and isinstance(top_goal.get('probability'), (int, float)):
        return {'list': 'goals', 'market': top_goal['market'], 'probability': top_goal['probability']}
    return sections['patterns'] if _scored(sections.get('patterns')) else None


def window(zone, scope, day=None, now=None, end_day=None):
    now = now or datetime.now(timezone.utc)
    try:
        tz = ZoneInfo(zone)
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise ValueError('Unknown timezone') from exc
    today = now.astimezone(tz).date()
    start_day = day if scope in ('date', 'range') else today + timedelta(days=scope == 'tomorrow')
    if start_day is None:
        raise ValueError('Choose a date')
    if scope == 'range' and (end_day is None or end_day < start_day):
        raise ValueError('Choose a valid date range')
    start = datetime.combine(start_day, time.min, tzinfo=tz)
    end = datetime.combine((end_day + timedelta(days=1)) if scope == 'range' else (start_day + timedelta(days=7 if scope == 'week' else 1)), time.min, tzinfo=tz)
    return max(start, now), end


def assemble(rows, *, zone='UTC', scope='week', day=None, end_day=None, leagues=(), now=None,
             variant='default'):
    now = now or datetime.now(timezone.utc)
    start, end = window(zone, scope, day, now, end_day)
    lists = {k: [] for k in ('standouts', *KINDS)}
    matches = []
    directory = {}
    missing = 0
    for row in rows:
        data = row['payload'].get(VARIANTS[variant])
        if data is None and variant != 'default':      # runs before D168: public lists
            data = row['payload'].get('discovery')
        if data is None:
            missing += 1
            continue
        f = {**data['fixture'],
             'home_crest_url': crest_url('teams', row.get('home_logo_file_id')),
             'away_crest_url': crest_url('teams', row.get('away_logo_file_id')),
             'league_logo_url': crest_url('leagues', row.get('league_logo_file_id'))}
        if f.get('league_id') is not None:
            directory[f['league_id']] = {k: f[k] for k in ('league_id', 'league', 'country', 'league_logo_url')}
        try:
            kickoff = datetime.fromisoformat(str(f['kickoff']).replace('Z', '+00:00'))
            inside = start <= kickoff < end and kickoff > now
        except (ValueError, TypeError):
            continue
        if not inside or (leagues and f.get('league_id') not in leagues):
            continue
        # Matches stays chronological. Its optional preview uses the strongest
        # already-qualified section pick; private scores never leave the API.
        leading = leading_pick(data, row['payload'].get('top_goal'))
        matches.append({**f, 'pick': None,
                        'preview': {k: leading.get(k) for k in PICK_FIELDS} if leading else None})
        for name, p in [('standouts', data.get('standout')), *data.get('sections', {}).items()]:
            if name in lists and p:
                lists[name].append({**f, 'pick': {k: p.get(k) for k in PICK_FIELDS}, '_score': p['score']})
    for entries in lists.values():
        entries.sort(key=lambda f: (-f['_score'], f['kickoff'], f['fixture_id']))
        for entry in entries:
            del entry['_score']
    return {'matches': sorted(matches, key=lambda f: (f['kickoff'], f['fixture_id'])), 'lists': lists, 'leagues': sorted(directory.values(), key=lambda x: (x['country'] or '', x['league'] or '')),
            'coverage': 'needs_refresh' if missing else 'ready', 'timezone': zone,
            'window': {'from': start.isoformat(), 'to': end.isoformat()}}


# Only the payload's `discovery` part and top Goals outlook row are read; the
# rest of match_analysis is the match page's and is several times larger.
ROW_COLUMNS = """latest.run_ds, latest.finished_at,
               CASE WHEN m.payload IS NOT NULL
                    THEN jsonb_build_object('discovery', m.payload->'discovery',
                                            'discovery_consensus', m.payload->'discovery_consensus',
                                            'top_goal', m.payload->'goals'->'rows'->0) END AS payload,
               f.fixture_status AS live_status,
               f.home_logo_file_id, f.away_logo_file_id, l.logo_file_id AS league_logo_file_id"""
ROW_JOINS = """LEFT JOIN raw.fact_fixtures f ON f.fixture_id = m.fixture_id
        LEFT JOIN dim.dim_leagues l ON l.league_id = f.league_id"""


def _result(rows, zone, scope, day, end_day, leagues, variant='default'):
    return {**assemble([r for r in rows if r['payload'] and r['live_status'] == 'NS'],
                       zone=zone, scope=scope, day=day, end_day=end_day, leagues=leagues,
                       variant=variant),
            **({'coverage': 'needs_refresh'} if not rows else {}),
            'run_ds': str(rows[0]['run_ds']) if rows else None,
            'run_finished_at': rows[0]['finished_at'].isoformat() if rows else None}


def _empty(zone, scope, day, end_day, leagues):
    return {**assemble([], zone=zone, scope=scope, day=day, end_day=end_day, leagues=leagues),
            'run_ds': None, 'run_finished_at': None, 'coverage': 'needs_refresh'}


def build_discover(cur, zone='UTC', scope='week', day=None, end_day=None, leagues=()):
    # Validate before touching the database.
    window(zone, scope, day, end_day=end_day)
    cur.execute("SELECT to_regclass('raw.engine_runs') IS NOT NULL AS ready")
    if not cur.fetchone()['ready']:
        return _empty(zone, scope, day, end_day, leagues)
    cur.execute(f"""WITH latest AS (SELECT run_ds, finished_at FROM raw.engine_runs
        WHERE status = 'complete' ORDER BY run_ds DESC LIMIT 1)
        SELECT {ROW_COLUMNS}
        FROM latest
        LEFT JOIN raw.match_analysis m USING (run_ds)
        {ROW_JOINS}""")
    return _result(cur.fetchall(), zone, scope, day, end_day, leagues)


# ---------------------------------------------------------------------------
# Cached read for the API. The snapshot changes once a day (the nightly engine
# run), so two levels, both per process:
#   rows      the query result for the latest complete run, reloaded when that
#             run changes, and at least every ROWS_TTL so fixture statuses and
#             crests that dbt updates without a new run still arrive;
#   response  the encoded JSON per (run, zone, scope, dates, leagues) for
#             RESPONSE_TTL, short because the window and the "not kicked off"
#             filter move with the clock.
# Each request still runs one indexed query on raw.engine_runs to learn the
# current run, so a new run is served on the next request after it completes.
# ---------------------------------------------------------------------------
ROWS_TTL = 15 * 60
RESPONSE_TTL = 60
RESPONSE_MAX = 256
_lock = threading.Lock()
_rows: dict = {"run": None, "at": 0.0, "rows": None}
_responses: "OrderedDict[tuple, tuple[float, bytes]]" = OrderedDict()


def clear_cache():
    with _lock:
        _rows.update(run=None, at=0.0, rows=None)
        _responses.clear()


def _run_rows(cur, run, now):
    with _lock:
        if _rows["run"] == run and now - _rows["at"] < ROWS_TTL:
            return _rows["rows"]
    cur.execute(f"""WITH latest AS (SELECT run_ds, finished_at FROM raw.engine_runs
        WHERE status = 'complete' AND run_ds = %s)
        SELECT {ROW_COLUMNS}
        FROM latest
        LEFT JOIN raw.match_analysis m USING (run_ds)
        {ROW_JOINS}""", (run[0],))
    rows = cur.fetchall()
    with _lock:
        _rows.update(run=run, at=now, rows=rows)
    return rows


def discover_json(cur, zone='UTC', scope='week', day=None, end_day=None, leagues=(),
                  variant='default'):
    """build_discover's response as JSON bytes, from the per-process cache."""
    window(zone, scope, day, end_day=end_day)          # validate first
    if variant not in VARIANTS:
        raise ValueError('Unknown Discover variant')
    cur.execute("SELECT to_regclass('raw.engine_runs') IS NOT NULL AS ready")
    if not cur.fetchone()['ready']:
        return json.dumps(_empty(zone, scope, day, end_day, leagues)).encode()
    cur.execute("""SELECT run_ds, finished_at FROM raw.engine_runs
        WHERE status = 'complete' ORDER BY run_ds DESC LIMIT 1""")
    latest = cur.fetchone()
    if latest is None:
        return json.dumps(_result([], zone, scope, day, end_day, leagues, variant)).encode()
    run = (latest['run_ds'], latest['finished_at'])
    key = (run, zone, scope, day, end_day, tuple(leagues), variant)
    now = clock.monotonic()
    with _lock:
        hit = _responses.get(key)
        if hit and now - hit[0] < RESPONSE_TTL:
            _responses.move_to_end(key)
            return hit[1]
    body = json.dumps(_result(_run_rows(cur, run, now), zone, scope, day, end_day, leagues, variant),
                      separators=(',', ':'), default=str).encode()
    with _lock:
        _responses[key] = (now, body)
        _responses.move_to_end(key)
        while len(_responses) > RESPONSE_MAX:
            _responses.popitem(last=False)
    return body
