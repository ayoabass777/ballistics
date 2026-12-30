# To-do

Open work only, most urgent first. Rewritten 2026-11-13; brought up to date
2026-12-13. Done items move to the archive
([docs/todo-archive-2026-11-13.md](docs/todo-archive-2026-11-13.md), with a
dated section per clean-up). Mark items done here with a date first.

Where things stand (2026-12-13): staging (`beta.ballistics.football`) deploys
from main; main `a7d19c7` (PR #58) is deployed. The nightly engine and
fixture runs are current (`raw.consensus_pool` through run 12 Dec; the weekly
refit rewrote the calibration files on 13 Dec). Since 18 Nov: live data (#39),
the long-run Bayesian prior and owner-only consensus Discover (D167–D168,
#54), matches leading with the most likely market (D169, #55), daily
bookmaker price capture (D170, #56), consensus team patterns and Goals outlook
on the owner's match page (D171–D172, #57–#58).

## Next two weeks

- [ ] **Wed 16 Dec: re-probe xG** for Hungary NB I, Ligue 2, Veikkausliiga,
  Virsliga, and the partial Superettan, Serbia, Slovakia (20 FT fixtures over
  120 days, add at ≥80%); method in `docs/xg_integration.md`.
- [ ] **~20 Dec: grade D168–D172 on finished games.** The owner's consensus
  standouts, Patterns list (D171 record check) and match page Goals outlook
  (D172) changed what shows; none is graded on finals yet. Compare hit rate
  and calibration with the public picks over the same fixtures.
- [ ] **Late Dec: first bookmaker edge report** (D170):
  `python -m engine.eval.bookmaker_odds report` once 2–3 weeks of finals are
  captured (capture started 9 Dec). Brier/log loss vs Pinnacle, and profit on
  70%+ picks by edge over the market at the best price and at Bet365, per
  market (team to score 2 included). Goals 1–4 has no single price, so no
  profit figure for it.

## Beta

- [ ] **Retention.** Only 2 of 6 testers came back after 2 Nov
  ([5 Nov report](docs/product/beta-activity-2026-11-05.md)). Ask the quieter
  testers what stopped them; interview tester A (most engaged). Feeds the
  wave 1 interviews in [distribution-plan.md](docs/product/distribution-plan.md).
- [ ] **Re-run the beta activity queries** to confirm the `/standouts` LCP
  improvement from PR #21 with tester readings, not owner ones.
- [ ] **Wave 2 invites** (D150: 10–15 testers in two waves). Decide after the
  retention answers.

## Retire the v1 server

v1 is offline since 2026-11-17 (DAGs paused, database backed up to
`~/Backups/ballistics-v1/`, containers stopped, `ballistics.football` 301s to
beta). Left:

- [ ] Copy the v1 backup off the Mac (S3 or another disk).
- [ ] The `ballistics-frontend` Worker still holds `ballistics.football` and
  `www` as Custom Domains. It gets no traffic (the redirect runs first) but
  its domains are what give the root and `www` DNS. To delete the Worker:
  detach the domains, then at once add proxied `AAAA 100::` records for the
  root and `www` so the redirect keeps working.
- [ ] **Take it down** (owner, Hetzner console): a final snapshot, then delete
  `vector-claw-01`. Remove its `~/.ssh/known_hosts` entry and archive the
  `football-stats-frontend` deploy notes.

## Live data follow-ups

PR #39 is merged: `raw.fixture_statistics` holds 43,238 rows and
`raw.fixture_xg` 14,811 (13 Dec).

- [ ] Check the 8 leagues added to `XG_LEAGUES` have their two-season xG
  backlog, then re-run `calibration_wf` before trusting their forecasts.
- [ ] Delete the merged branches `live-data-combined`, `live-results-promotion`,
  `live-fulltime-stats`, `xg-more-leagues` and `todo-live-data-checkpoints`
  (still on GitHub).

## Live scores and Matches

- [ ] **Watch live scores on a full matchday on staging** (planned for 14–15
  Nov; no result recorded): the poller keeps up at peak (~95 concurrent fixtures), scores match
  the final `raw_fixtures` result, and the Match details live card updates.
  Design and numbers: `docs/live_scores.md`, only on branch
  `live-scores-phase1` (copy it to main before retiring the branch).
- [ ] **Decide who sees live Matches.** It is account-gated today (owner and
  the `matches_first_beta` flag). Open it to all testers once the matchday
  check passes.
- [ ] Retire branch `live-scores-phase1`: PR #26 shipped its code through
  `codex/owner-live-matches`, now on main (PR #38, 2026-11-18), all but
  `docs/live_scores.md`. `codex/owner-live-matches` is fully merged and can go too. The `../ballistics-live` worktree still has
  uncommitted owner changes; review them before deleting the branch.

### Live data: three branches closed 2026-11-16, ready to reopen

Built and tested 2026-11-16, then closed by the owner. Each branch is pushed
and can be reopened as is. If more than one ships, renumber the later
migration: both live branches add `0004` (the local DB has
`0004_fixture_statistics` applied).

- [ ] **Decide by Fri 20 Nov whether to reopen any**, so a deploy lands
  before the weekend of 21–22 Nov and can be checked on a full matchday.
  - `live-results-promotion` (PR #30): final results from the live poller go
    straight into `raw_fixtures` at full time; the nightly update re-checks
    each one and rewrites only those the provider changed (alert lists them).
    Also: every load rejects a final status without a score, and the loader
    no longer takes an exclusive lock on `raw_fixtures` each run.
  - `live-fulltime-stats` (PR #31): full-time match stats (corners, shots,
    possession, cards, xG) from the poller's existing by-id fetch into
    `raw.fixture_statistics`, no extra calls. Local check: 394 of 499 finals
    had stats.
  - `xg-more-leagues` (PR #32): 8 leagues added to `XG_LEAGUES` (Argentina,
    Austria, Croatia, Romania, Greece, Liga MX, Eerste Divisie, J1); 26 → 34.
- [ ] **If #30 or #31 ships: check the first matchday after deploy** — poller
  log `Promoted N live final results` and `Stored N full-time statistics`.
- [ ] **If #30 ships: check the next morning** — `fixture_update_dag`
  `load_updates` log `Swept N live results: … unchanged, … corrected`; any
  correction alert names the matches.
- [ ] **If #32 ships: three nights after deploy** — the 8 leagues' last 120
  days (~710 fixtures) are in `raw.fixture_xg`; then re-run `calibration_wf`
  before trusting their forecasts. **Fifteen nights after:** the two-season
  backlog (~3,700 fixtures, 250 a night) is done.
- [ ] **Wed 16 Dec: re-probe xG** for the leagues that only started having it
  (Hungary NB I, Ligue 2, Finland Veikkausliiga, Latvia Virsliga) and the
  partial ones (Superettan, Serbia, Slovakia 60–65%). Method: 20 FT fixtures
  over the last 120 days, add at ≥80%. The 16 Nov results are in
  `docs/xg_integration.md` on branch `xg-more-leagues` only.

## First visit speed

~4 s cold before Discover cards appear.

- [ ] Make the Discover response smaller (1.1 MB raw, ~170 KB gzipped, 522 matches).
- [ ] Run the account calls (`/me`, saved, saved ids, leagues, preferences) in parallel.
- [ ] Record redirect time separately from server time in `page_speed`.
- [ ] Optional: record the source page on `match_opened`.

## Staging operations

- [ ] **Deploy only through `deploy_staging.sh`, one at a time.** On 18 Nov a
  hand checkout landed 18 s into a scripted deploy (images and `RELEASES`
  disagreed until a redeploy), and 15 hand-built frontend images (~23 GB,
  tags the deploy's prune never matches) filled the disk to 81%. They are
  deleted (disk 37%). Don't wipe the build cache to free space: the deploy
  keeps it at ≤ 10 GB, and a cold rebuild slowed the 18 Nov hotfix.
- [ ] **Clean up after the refit change** (the weekly refit runs fine; it last
  rewrote the calibration files on 13 Dec): on the server, delete
  `~/runtime-backup-2026-11-18`, `~/runtime-before-deploy.sha256`,
  `~/match_over_1_5-2026-11-18.csv` and `/srv/ballistics/engine/eval/watch/`.
- [ ] Remove `engine/eval/watch` from `RUNTIME_FILES` in `deploy_staging.sh`
  (nothing writes it since #35; harmless until then).
- [ ] Hetzner weekly snapshots (owner, Hetzner console).
- [ ] `saved_snapshot_maintenance` can't run in the Airflow image (SQLAlchemy
  1.4 vs the account API's 2.x), so it stays paused. Move it to a
  DockerOperator on the account API image **before Feb 2027**, when the last
  pre-made Saved partition runs out.
- [ ] Remove the leftover `deploy/OWNER_PREVIEW_RELEASES` on the server (from
  the hand-built owner preview; releases are in `deploy/RELEASES` again).

## Codebase audit follow-ups

Triage (unit 6.4, 2026-11-11) and each finding's evidence and retest are in
[docs/codebase-audit-map.md](docs/codebase-audit-map.md). The P0 (engine
quorum gate and DAG test) is done: PR #27, release `bac3aba0650`, 2026-11-13.

- [ ] Commit the audit map's 6.4 triage entry (uncommitted on
  `match-preview-and-docs` on 2026-11-13).
- [ ] **P1, data correctness:**
  - bootstrap metadata validation (2.1)
  - fixture response rate limiting (2.2)
  - partial xG (2.4)
  - replay errors and snapshot ordering (2.5)
  - detector event scope (3.2)
  - daily flow: latest-run status (3.3)
  - staging late or equal-timestamp rows (4.1)
  - intermediate and mart fixture coverage (4.2–4.3)
  - Elo backfills and result corrections: replay from the earliest changed kickoff (5.1)
  - forecast settlement for replaced snapshots (5.3)
- [ ] **P2, operations and API bounds:**
  - environment precedence and image/dependency pins (1.2–1.3)
  - whether side-task failures should block dbt and the engine (3.1)
  - a maximum range or pagination for Discover (5.4)
  - dbt data tests in a controlled gate; CI only compiles (6.2)
- [ ] **P3, cleanup:** the smaller follow-ups in units 1.2, 1.3, 2.1–2.2, 3.2,
  5.5 and 6.2; do them alongside related work.

## Engine

- [ ] Decide whether to drop the dead betting data: `raw.sportybet_odds` and the
  `est_odds/real_odds/odds/ev/has_odds` columns of `raw.consensus_pool` (kept, D149).
- [ ] Rename `sportybet_market` / `sportybet_selection` to neutral market names
  (pool rows, `raw.consensus_pool`, grading, dashboard, tests). Deferred in D149.
- [ ] Smaller: unused `threshold` CLI param in `predict_upcoming`; `int(NaN)` on
  missing goals in calibration scripts; empty `IN ()` SQL edge cases.

Parked (owner, 2026-10-20: no engine rework; flag concrete problems instead):
learned stacker to replace tier voting (would also fix Bayesian signals counted
twice in `avg_conf`); gating Bayesian picks on edge over the base rate;
aligning backtest and live Bayesian base rates; Poisson bias rechecks.

## Pipeline and API

- [ ] `/home/streaks` and `/explore/streaks` return 503 on staging: they read
  `public.team_form`, an old-project table staging never had. Only the old
  `/explore` and `/redesign` pages call them, not the beta pages. Drop the
  endpoints, or build `team_form` in dbt if those pages come back.
- [ ] ~110 past-season fixtures still NS from postponements (Egyptian league,
  USL Tormenta). Not shown anywhere (current-season readers only); clean up
  or mark them if the old seasons are ever reloaded.

## Product and design

Details: [docs/product/implementation-status.md](docs/product/implementation-status.md).

- [ ] Desktop Match details: production implementation; sidebar and H2H
  prototype navigation regression
  ([desktop-match-details-todo.md](docs/product/desktop-match-details-todo.md)).
- [ ] Design backlog: onboarding / first run; real Strength content (settle
  the Naples label and Big dog threshold rule first); consistent mock/live labels.
- [ ] Figma: Settings (timezone, followed leagues) not designed; Settings
  ships as implemented (D152).
- [ ] After beta: fuller `data_quality` treatment on the match page; D146
  evidence-depth bar (Focused / More context / Full view). Both deferred, D152.
