-- +goose Up
ALTER TABLE run_windows
    ADD COLUMN status_samples integer NOT NULL DEFAULT 0 CHECK (status_samples BETWEEN 0 AND sample_count),
    ADD COLUMN failed_samples integer NOT NULL DEFAULT 0 CHECK (failed_samples BETWEEN 0 AND status_samples);

CREATE TABLE run_latency_buckets (
    run_id uuid NOT NULL,
    route varchar(128) COLLATE "C" NOT NULL,
    window_start timestamptz NOT NULL,
    upper_ms integer NOT NULL CHECK (upper_ms BETWEEN 0 AND 86400000),
    sample_count integer NOT NULL CHECK (sample_count BETWEEN 1 AND 60001),
    PRIMARY KEY (run_id, route, window_start, upper_ms),
    FOREIGN KEY (run_id, route, window_start) REFERENCES run_windows (run_id, route, window_start) ON DELETE CASCADE
);

-- +goose Down
DROP TABLE run_latency_buckets;
ALTER TABLE run_windows DROP COLUMN failed_samples, DROP COLUMN status_samples;
