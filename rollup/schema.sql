CREATE TABLE IF NOT EXISTS archive_aggregators (
    incarnation_id bigint NOT NULL REFERENCES incarnations(id),
    name text NOT NULL,
    version integer NOT NULL CHECK (version > 0),
    code_sha256 text NOT NULL,
    start_height bigint NOT NULL CHECK (start_height > 0),
    store_profile text NOT NULL DEFAULT '',
    next_height bigint NOT NULL,
    receipt_from bigint NOT NULL,
    expired_through bigint NOT NULL DEFAULT 0,
    state jsonb NOT NULL DEFAULT 'null',
    rolling_sha256 text NOT NULL DEFAULT '',
    last_hash text NOT NULL DEFAULT '',
    CHECK (start_height <= receipt_from AND receipt_from <= next_height),
    CHECK (expired_through < receipt_from),
    PRIMARY KEY (incarnation_id, name, version)
);

CREATE TABLE IF NOT EXISTS archive_receipts (
    incarnation_id bigint NOT NULL,
    name text NOT NULL,
    version integer NOT NULL,
    from_height bigint NOT NULL CHECK (from_height > 0),
    through_height bigint NOT NULL CHECK (through_height >= from_height),
    block_hash text NOT NULL,
    code_sha256 text NOT NULL,
    input_sha256 text NOT NULL,
    receipt_id text NOT NULL UNIQUE,
    summary jsonb NOT NULL CHECK (jsonb_typeof(summary) = 'object'),
    block_month date NOT NULL,
    PRIMARY KEY (incarnation_id, name, version, through_height),
    FOREIGN KEY (incarnation_id, name, version)
        REFERENCES archive_aggregators(incarnation_id, name, version)
);
CREATE INDEX IF NOT EXISTS archive_receipts_month
    ON archive_receipts(block_month, incarnation_id, name, version, through_height);
