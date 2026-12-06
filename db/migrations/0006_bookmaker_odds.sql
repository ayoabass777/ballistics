-- Bookmaker prices next to our chances (D170). Written by
-- engine/eval/bookmaker_odds.py (engine_predict DAG, capture_odds task, after
-- consensus); graded by `python -m engine.eval.bookmaker_odds report`.
-- engine_market_chances: our consensus chance per run, fixture and market.
-- bookmaker_odds: each bookmaker's price and de-margined chance, API-Football /odds.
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
