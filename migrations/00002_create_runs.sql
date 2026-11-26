-- +goose Up
CREATE TABLE test_runs (
    run_id uuid PRIMARY KEY,
    revision varchar(128) NOT NULL,
    scenario varchar(128) NOT NULL,
    route varchar(128) COLLATE "C" NOT NULL,
    environment varchar(128) NOT NULL,
    rate integer NOT NULL CHECK (rate BETWEEN 1 AND 500),
    duration_seconds integer NOT NULL CHECK (duration_seconds BETWEEN 1 AND 600),
    warmup_seconds integer NOT NULL CHECK (warmup_seconds BETWEEN 0 AND 3600),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    finished_at timestamptz,
    status text NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'complete', 'incomplete')),
    accepted_samples integer NOT NULL DEFAULT 0 CHECK (accepted_samples BETWEEN 0 AND 60001),
    accepted_sum_ms bigint NOT NULL DEFAULT 0 CHECK (accepted_sum_ms BETWEEN 0 AND accepted_samples::bigint * 86400000),
    expected_samples integer CHECK (expected_samples BETWEEN 0 AND 60001),
    expected_sum_ms bigint CHECK (expected_sum_ms BETWEEN 0 AND expected_samples::bigint * 86400000),
    dropped_iterations integer CHECK (dropped_iterations BETWEEN 0 AND 60001),
    CHECK (rate * duration_seconds <= 60000),
    CHECK ((status = 'running' AND finished_at IS NULL AND expected_samples IS NULL
             AND expected_sum_ms IS NULL AND dropped_iterations IS NULL)
        OR (status <> 'running' AND finished_at IS NOT NULL AND expected_samples IS NOT NULL
             AND expected_sum_ms IS NOT NULL AND dropped_iterations IS NOT NULL)),
    CHECK (status <> 'complete' OR (accepted_samples = expected_samples AND expected_samples > 0
            AND accepted_sum_ms = expected_sum_ms AND dropped_iterations = 0))
);

CREATE INDEX test_runs_history_idx ON test_runs (created_at DESC, run_id DESC);
CREATE INDEX test_runs_retention_idx ON test_runs (COALESCE(finished_at, created_at));

CREATE TABLE run_windows (
    run_id uuid NOT NULL REFERENCES test_runs (run_id) ON DELETE CASCADE,
    route varchar(128) COLLATE "C" NOT NULL,
    window_start timestamptz NOT NULL CHECK (
        isfinite(window_start) AND window_start = date_trunc('minute', window_start, 'UTC')
    ),
    sample_count integer NOT NULL CHECK (sample_count BETWEEN 1 AND 60001),
    sum_ms bigint NOT NULL,
    min_ms integer NOT NULL CHECK (min_ms BETWEEN 0 AND 86400000),
    max_ms integer NOT NULL CHECK (max_ms BETWEEN min_ms AND 86400000),
    PRIMARY KEY (run_id, route, window_start),
    CHECK (sum_ms BETWEEN sample_count::bigint * min_ms AND sample_count::bigint * max_ms)
);

-- +goose Down
DROP TABLE run_windows;
DROP TABLE test_runs;
