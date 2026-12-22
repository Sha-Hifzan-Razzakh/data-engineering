-- Counterparty clustering, review and identity tables (E1-PR-33), per the P5 columns tab.
-- silver.match_cluster is kept per run; silver.counterparty_xref is the current mapping of
-- every source record to one counterparty_id (rule M01). Review decisions live in ctl so a
-- rebuild of silver never loses a reviewer's work.
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS ctl;

-- counterparty_id = 'CP' + 8 digits from this sequence; ids are never reused.
CREATE SEQUENCE IF NOT EXISTS silver.counterparty_id_seq START 1 MINVALUE 1 NO CYCLE;

CREATE TABLE IF NOT EXISTS silver.match_cluster (
    run_id          bigint      NOT NULL,
    source          text        NOT NULL,
    source_key      text        NOT NULL,
    component_id    bigint      NOT NULL CHECK (component_id > 0),
    counterparty_id text        NOT NULL CHECK (counterparty_id ~ '^CP[0-9]{8}$'),
    id_assignment   text        NOT NULL
        CHECK (id_assignment IN ('carried', 'new', 'split_new', 'merge_survivor', 'merge_retired')),
    cluster_size    integer     NOT NULL CHECK (cluster_size > 0),
    guard_reason    text        CHECK (guard_reason IN ('giant_cluster', 'multiple_lei')),
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, source, source_key)
);
CREATE INDEX IF NOT EXISTS match_cluster_cp ON silver.match_cluster (run_id, counterparty_id);

CREATE TABLE IF NOT EXISTS silver.counterparty_xref (
    source               text         NOT NULL,
    source_key           text         NOT NULL,
    counterparty_id      text         NOT NULL CHECK (counterparty_id ~ '^CP[0-9]{8}$'),
    match_method         text         NOT NULL
        CHECK (match_method IN ('deterministic', 'fuzzy_auto', 'reviewer', 'singleton')),
    score                numeric(5,4) CHECK (score BETWEEN 0 AND 1),
    first_matched_run_id bigint       NOT NULL,
    last_changed_run_id  bigint       NOT NULL,
    _updated_at          timestamptz  NOT NULL DEFAULT now(),
    PRIMARY KEY (source, source_key)
);
CREATE INDEX IF NOT EXISTS counterparty_xref_cp ON silver.counterparty_xref (counterparty_id);

-- One row per pair queued for a reviewer. pair_key is the same SHA-256 as pair_id, so a
-- pair keeps one key across runs; at most one open row per pair.
CREATE TABLE IF NOT EXISTS ctl.match_review (
    review_id        bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    pair_key         char(64)     NOT NULL,
    created_run_id   bigint       NOT NULL,
    last_seen_run_id bigint       NOT NULL,
    queue_reason     text         NOT NULL
        CHECK (queue_reason IN ('score_band', 'giant_cluster', 'multiple_lei')),
    left_source      text         NOT NULL,
    left_key         text         NOT NULL,
    left_name        text         NOT NULL,
    right_source     text         NOT NULL,
    right_key        text         NOT NULL,
    right_name       text         NOT NULL,
    total_score      numeric(5,4) CHECK (total_score BETWEEN 0 AND 1),
    feature_scores   jsonb        NOT NULL DEFAULT '{}',
    status           text         NOT NULL DEFAULT 'open'
        CHECK (status IN ('open', 'decided', 'expired')),
    decision         text         CHECK (decision IN ('match', 'no_match')),
    decided_by       text,
    decided_at       timestamptz,
    reason           text,
    created_at       timestamptz  NOT NULL DEFAULT now(),
    CHECK (left_source || ':' || left_key < right_source || ':' || right_key),
    CHECK (status <> 'decided'
           OR (decision IS NOT NULL AND decided_by IS NOT NULL AND decided_at IS NOT NULL
               AND reason IS NOT NULL AND btrim(reason) <> ''))
);
CREATE UNIQUE INDEX IF NOT EXISTS match_review_one_open
    ON ctl.match_review (pair_key) WHERE status = 'open';
CREATE INDEX IF NOT EXISTS match_review_pair ON ctl.match_review (pair_key);

-- Reviewer decisions in force. A later decision or an undo closes the row (valid_to): that
-- is the unmerge path. At most one open decision per pair.
CREATE TABLE IF NOT EXISTS ctl.match_decision (
    pair_key     char(64)    NOT NULL,
    decision     text        NOT NULL CHECK (decision IN ('match', 'no_match')),
    review_id    bigint      NOT NULL REFERENCES ctl.match_review (review_id),
    valid_from   timestamptz NOT NULL DEFAULT clock_timestamp(),
    valid_to     timestamptz,
    closed_by    text,
    close_reason text,
    PRIMARY KEY (pair_key, valid_from),
    CHECK (valid_to IS NULL OR valid_to >= valid_from)
);
CREATE UNIQUE INDEX IF NOT EXISTS match_decision_one_current
    ON ctl.match_decision (pair_key) WHERE valid_to IS NULL;

CREATE TABLE IF NOT EXISTS ctl.counterparty_event (
    event_id                bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id                  bigint      NOT NULL,
    event_type              text        NOT NULL
        CHECK (event_type IN ('created', 'merged', 'split', 'unmerged', 'retired',
                              'successor_set')),
    counterparty_id         text        NOT NULL,
    related_counterparty_id text,
    source_keys_moved       jsonb,
    cause                   text        NOT NULL
        CHECK (cause IN ('fuzzy_auto', 'deterministic', 'reviewer', 'fdic_merger',
                         'gleif_successor', 'new_record', 'source_removed')),
    review_id               bigint,
    created_at              timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS counterparty_event_cp ON ctl.counterparty_event (counterparty_id);
CREATE INDEX IF NOT EXISTS counterparty_event_run ON ctl.counterparty_event (run_id);
