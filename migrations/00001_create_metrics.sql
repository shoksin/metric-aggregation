-- +goose Up
CREATE TABLE processed_batches (
    batch_id uuid PRIMARY KEY,
    body_hash bytea NOT NULL CHECK (octet_length(body_hash) = 32),
    processed_at timestamptz NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX processed_batches_processed_at_idx ON processed_batches (processed_at);

CREATE TABLE metric_windows (
    metric_name text COLLATE "C" NOT NULL CHECK (metric_name = 'request_duration_ms'),
    service varchar(63) COLLATE "C" NOT NULL CHECK (octet_length(service) BETWEEN 1 AND 63),
    route varchar(128) COLLATE "C" NOT NULL CHECK (octet_length(route) BETWEEN 1 AND 128),
    window_start timestamptz NOT NULL CHECK (
        isfinite(window_start) AND window_start = date_trunc('minute', window_start, 'UTC')
    ),
    sample_count numeric NOT NULL CHECK (
        sample_count > 0 AND sample_count < 'Infinity'::numeric AND sample_count = trunc(sample_count)
    ),
    sum_ms numeric NOT NULL CHECK (sum_ms = trunc(sum_ms)),
    min_ms integer NOT NULL CHECK (min_ms BETWEEN 0 AND 86400000),
    max_ms integer NOT NULL CHECK (max_ms BETWEEN min_ms AND 86400000),
    PRIMARY KEY (metric_name, service, route, window_start),
    CHECK (sum_ms BETWEEN sample_count * min_ms AND sample_count * max_ms)
);

CREATE INDEX metric_windows_window_start_idx ON metric_windows (window_start);

-- +goose Down
DROP TABLE metric_windows;
DROP TABLE processed_batches;
