-- M12: analysis results of post-storage workflows (ADR-0023, ADR-0024). Review before applying to a
-- local database. Safe to run repeatedly. Requires 004_query_reader.sql.
-- The operator creates the login in telemetrix_analysis_writer and sets its password interactively
-- (deploy/workflows/README.md). No secret belongs in this file.

-- One row per analysis, Tag and window; repeating a window replaces the row.
CREATE TABLE IF NOT EXISTS tag_window_analysis (
    analysis text NOT NULL,
    tag_id integer NOT NULL REFERENCES tag,
    window_start timestamptz NOT NULL,              -- source time, UTC
    window_seconds integer NOT NULL CHECK (window_seconds > 0),
    good_count integer NOT NULL CHECK (good_count >= 0),
    uncertain_count integer NOT NULL CHECK (uncertain_count >= 0),
    bad_count integer NOT NULL CHECK (bad_count >= 0),
    null_count integer NOT NULL CHECK (null_count >= 0),
    min_value double precision,
    max_value double precision,
    mean_value double precision,
    median_value double precision,
    mad_value double precision,                     -- median absolute deviation
    outlier_count integer CHECK (outlier_count >= 0), -- null: not enough evidence
    outlier_threshold double precision NOT NULL,
    analysis_version text NOT NULL,
    flow_run_id uuid NOT NULL,                      -- the Prefect flow run that computed the row
    computed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (analysis, tag_id, window_start, window_seconds)
);
CREATE INDEX IF NOT EXISTS tag_window_analysis_window ON tag_window_analysis(window_start DESC);

-- The end of the last processed window that held Measurements.
CREATE TABLE IF NOT EXISTS analysis_watermark (
    analysis text NOT NULL,
    asset_id text NOT NULL REFERENCES asset,
    window_seconds integer NOT NULL CHECK (window_seconds > 0),
    processed_until timestamptz NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (analysis, asset_id, window_seconds)
);

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'telemetrix_analysis_writer') THEN
        CREATE ROLE telemetrix_analysis_writer NOLOGIN;
    END IF;
END $$;

-- Read telemetry like any consumer; write only the two tables above, and never delete.
GRANT telemetrix_reader TO telemetrix_analysis_writer;
GRANT SELECT ON tag_window_analysis, analysis_watermark TO telemetrix_reader;
GRANT INSERT, UPDATE ON tag_window_analysis, analysis_watermark TO telemetrix_analysis_writer;
