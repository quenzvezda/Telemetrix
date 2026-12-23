-- M14: lineage of transformation output (ADR-0029, ADR-0030). Review before applying to a local database.
-- Safe to run repeatedly. Requires 003_transformations.sql. The Transformer needs it to run with
-- Transformations__Enabled=true; without scripting nothing here is used.
-- Scripts, parameters and inputs are stored as they are, and every login in telemetrix_reader can read them:
-- keep secrets out of scripts and parameters.

-- The text of each script version. The check ties them together, so neither can change alone.
CREATE TABLE IF NOT EXISTS transformation_script (
    script_version text PRIMARY KEY,
    source text NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    CHECK (script_version = 'sha256:' || encode(sha256(convert_to(source, 'UTF8')), 'hex'))
);

-- Everything besides the Batch that decides a run, once for all runs that used it. The digest covers the exact
-- text, which json keeps; jsonb would rewrite numbers and the order of keys.
CREATE TABLE IF NOT EXISTS transformation_definition (
    definition_id text PRIMARY KEY,
    document json NOT NULL,                        -- entryPoint, context (as the script receives it), runtime
    label text NOT NULL GENERATED ALWAYS AS (document #>> '{context,label}') STORED,
    script_version text NOT NULL GENERATED ALWAYS AS (document #>> '{context,version}') STORED REFERENCES transformation_script,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    CHECK (definition_id = 'sha256:' || encode(sha256(convert_to(document::text, 'UTF8')), 'hex'))
);

-- Null for an unknown label, and for runs from before this migration.
ALTER TABLE transformation_run ADD COLUMN IF NOT EXISTS definition_id text REFERENCES transformation_definition;
-- When the script was called. processed_at is when the result was stored.
ALTER TABLE transformation_run ADD COLUMN IF NOT EXISTS calculated_at timestamptz;
ALTER TABLE transformation_run ADD COLUMN IF NOT EXISTS run_number integer NOT NULL DEFAULT 1 CHECK (run_number > 0);
-- dead_letter_replay.replay_id when a replay produced this run, null for the live stream. Not a reference, because
-- scripting does not need migration 006.
ALTER TABLE transformation_run ADD COLUMN IF NOT EXISTS replay_id uuid;

-- Failed runs that a replay replaced (ADR-0028). transformation_run holds the run that counts.
CREATE TABLE IF NOT EXISTS transformation_run_history (
    batch_id uuid NOT NULL,
    label text NOT NULL,
    run_number integer NOT NULL,
    script_version text,
    definition_id text REFERENCES transformation_definition,
    reason text NOT NULL,
    error text,
    input_count integer NOT NULL,
    duration_ms double precision NOT NULL,
    calculated_at timestamptz,
    processed_at timestamptz NOT NULL,
    replay_id uuid,
    replaced_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (batch_id, label, run_number)
);

-- A run says what happened, so it is written once.
CREATE OR REPLACE FUNCTION refuse_run_update() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'a recorded transformation run is never changed' USING ERRCODE = 'check_violation';
END $$;
CREATE OR REPLACE TRIGGER transformation_run_final BEFORE UPDATE ON transformation_run
    FOR EACH ROW EXECUTE FUNCTION refuse_run_update();
CREATE OR REPLACE TRIGGER transformation_run_history_final BEFORE UPDATE ON transformation_run_history
    FOR EACH ROW EXECUTE FUNCTION refuse_run_update();

-- What a succeeded run was made of. Dropped with the Measurements it explains: by source time, after the same 30 days.
-- Not a reference to transformation_run: every new chunk would lock that table while Batches are being stored.
CREATE TABLE IF NOT EXISTS transformation_evidence (
    last_sample_at timestamptz NOT NULL,           -- latest source timestamp of the input
    batch_id uuid NOT NULL,
    label text NOT NULL,
    input json NOT NULL,                           -- the batch argument as the script received it
    output json NOT NULL,                          -- derived Samples with the inputs they were made from
    UNIQUE (batch_id, label, last_sample_at)
);
SELECT create_hypertable('transformation_evidence', by_range('last_sample_at'),
    create_default_indexes => false, if_not_exists => true);
SELECT add_retention_policy('transformation_evidence', INTERVAL '30 days', if_not_exists => true);
