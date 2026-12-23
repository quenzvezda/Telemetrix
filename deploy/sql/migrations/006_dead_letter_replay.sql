-- M13: attempts to replay dead letters (ADR-0027). Review before applying to a local database.
-- Safe to run repeatedly. Required only when the Transformer runs with Replay__Enabled=true.

CREATE TABLE IF NOT EXISTS dead_letter_replay (
    replay_id uuid PRIMARY KEY,                    -- header replay.id on plant.telemetry.replay
    -- Together they name the dead letter: offsets start again when the topic is recreated.
    dlq_offset bigint NOT NULL CHECK (dlq_offset >= 0),
    rejected_at timestamptz NOT NULL,
    attempt integer NOT NULL CHECK (attempt > 0),
    reason text NOT NULL,
    scope text NOT NULL CHECK (scope IN ('batch','samples','transformation')),
    -- From the payload, and not references: the Asset may be unknown to the database.
    asset_id text NOT NULL,
    batch_id uuid NOT NULL,
    sample_count integer NOT NULL CHECK (sample_count > 0),
    first_sample_at timestamptz NOT NULL,
    last_sample_at timestamptz NOT NULL,
    operator text NOT NULL,
    note text,
    requested_at timestamptz NOT NULL DEFAULT now(),
    destination text NOT NULL,
    -- What Kafka told the command; unknown when it never answered, so the replay may exist.
    publication text NOT NULL DEFAULT 'pending' CHECK (publication IN ('pending','acknowledged','failed','unknown')),
    published_partition integer,
    published_offset bigint,
    published_at timestamptz,
    publication_error text,
    -- What the Transformer did; null until it has processed the replay.
    outcome text CHECK (outcome IN ('stored','partly-stored','rejected')),
    processed_at timestamptz,
    stored_count integer CHECK (stored_count >= 0),
    duplicate_count integer CHECK (duplicate_count >= 0),
    rejected_count integer CHECK (rejected_count >= 0),
    detail text,
    UNIQUE (dlq_offset, rejected_at, attempt),
    CHECK ((outcome IS NULL) = (processed_at IS NULL)),
    -- Processing a replay proves that it was published.
    CHECK (outcome IS NULL OR publication = 'acknowledged')
);
CREATE INDEX IF NOT EXISTS dead_letter_replay_requested ON dead_letter_replay(requested_at DESC);
