-- Counterparty matching work tables (E1-PR-32), per the P5 columns tab.
-- silver.match_name persists (refreshed per source each run); candidate pairs and scores are
-- kept per run so a run can be inspected and compared with the last one.
CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE IF NOT EXISTS silver.match_name (
    source          text        NOT NULL
        CHECK (source IN ('cfpb', 'fdic', 'gleif', 'dld_developer', 'dld_office')),
    source_key      text        NOT NULL,
    variant_no      smallint    NOT NULL CHECK (variant_no >= 0),  -- 0 main name, 1+ GLEIF other names
    name_raw        text        NOT NULL,
    name_std        text        NOT NULL,
    name_tokens     text[]      NOT NULL,
    block_key       text        NOT NULL,                          -- first token | country
    country         char(2),
    region          text,                                          -- US state or emirate
    city            text,
    website_domain  text,
    lei             char(20),
    fdic_cert       integer,
    registry_id     text,
    _run_id         bigint      NOT NULL,
    _updated_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (source, source_key, variant_no)
);
CREATE INDEX IF NOT EXISTS match_name_block ON silver.match_name (block_key);
CREATE INDEX IF NOT EXISTS match_name_lei ON silver.match_name (lei) WHERE lei IS NOT NULL;

CREATE TABLE IF NOT EXISTS silver.match_candidate_pair (
    run_id          bigint      NOT NULL,
    pair_id         char(64)    NOT NULL,  -- SHA-256 of the two source:source_key values, sorted
    left_source     text        NOT NULL,
    left_key        text        NOT NULL,
    right_source    text        NOT NULL,
    right_key       text        NOT NULL,
    block_key       text        NOT NULL,
    blocking_rule   text        NOT NULL
        CHECK (blocking_rule IN ('first_token_country', 'shared_identifier', 'website_domain')),
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, pair_id),
    CHECK (left_source || ':' || left_key < right_source || ':' || right_key)
);

CREATE TABLE IF NOT EXISTS silver.match_score (
    run_id             bigint       NOT NULL,
    pair_id            char(64)     NOT NULL,
    deterministic_key  text,
    jaro_winkler_name  numeric(5,4) NOT NULL CHECK (jaro_winkler_name BETWEEN 0 AND 1),
    token_set_ratio    numeric(5,4) NOT NULL CHECK (token_set_ratio BETWEEN 0 AND 1),
    location_score     numeric(5,4) NOT NULL CHECK (location_score BETWEEN 0 AND 1),
    location_known     boolean      NOT NULL,  -- false: weights renormalised over name and tokens
    total_score        numeric(5,4) NOT NULL CHECK (total_score BETWEEN 0 AND 1),
    decision           text         NOT NULL
        CHECK (decision IN ('auto_match', 'review', 'no_match', 'forced_match', 'forced_no_match')),
    decision_source    text         NOT NULL
        CHECK (decision_source IN ('deterministic', 'threshold', 'reviewer')),
    review_id          bigint,                 -- set by E1-PR-33 when a reviewer forced it
    scored_at          timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, pair_id),
    FOREIGN KEY (run_id, pair_id) REFERENCES silver.match_candidate_pair (run_id, pair_id)
        ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS match_score_decision ON silver.match_score (run_id, decision);
