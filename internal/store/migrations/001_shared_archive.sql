CREATE TABLE lanes (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    slug text NOT NULL,
    incarnation integer NOT NULL CHECK (incarnation > 0),
    chain_id text NOT NULL,
    anchor_height bigint NOT NULL CHECK (anchor_height > 0),
    anchor_hash bytea NOT NULL CHECK (octet_length(anchor_hash) = 32),
    UNIQUE (slug, incarnation)
);

CREATE TABLE archive_retention (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    first_keep_month date
);
INSERT INTO archive_retention DEFAULT VALUES;

CREATE TABLE archive_partition_months (
    month date PRIMARY KEY
);

CREATE TABLE blocks (
    lane_id bigint NOT NULL REFERENCES lanes(id),
    block_month date NOT NULL,
    height bigint NOT NULL CHECK (height > 0),
    block_time timestamptz NOT NULL,
    block_hash bytea NOT NULL CHECK (octet_length(block_hash) = 32),
    parent_hash bytea CHECK (octet_length(parent_hash) = 32),
    proposer_address bytea,
    header jsonb NOT NULL,
    last_commit jsonb,
    block_results jsonb NOT NULL,
    CHECK (block_month = date_trunc('month', block_time AT TIME ZONE 'UTC')::date),
    PRIMARY KEY (lane_id, block_month, height)
) PARTITION BY RANGE (block_month);

CREATE INDEX blocks_lane_height_idx ON blocks (lane_id, height);
CREATE INDEX blocks_lane_time_idx ON blocks (lane_id, block_time);

CREATE TABLE transactions (
    lane_id bigint NOT NULL,
    block_month date NOT NULL,
    height bigint NOT NULL,
    tx_index integer NOT NULL CHECK (tx_index >= 0),
    tx_hash bytea NOT NULL CHECK (octet_length(tx_hash) = 32),
    raw_tx bytea NOT NULL,
    result_code bigint NOT NULL CHECK (result_code BETWEEN 0 AND 4294967295),
    gas_wanted bigint NOT NULL,
    gas_used bigint NOT NULL,
    memo text NOT NULL,
    PRIMARY KEY (lane_id, block_month, height, tx_index)
) PARTITION BY RANGE (block_month);

CREATE INDEX transactions_by_hash ON transactions (lane_id, tx_hash, height DESC, tx_index DESC);
CREATE INDEX transactions_by_height ON transactions (lane_id, height DESC, tx_index DESC);

CREATE TABLE messages (
    lane_id bigint NOT NULL,
    block_month date NOT NULL,
    height bigint NOT NULL,
    tx_index integer NOT NULL,
    message_index integer NOT NULL CHECK (message_index >= 0),
    type_url text NOT NULL,
    sender text,
    contract_address text,
    body jsonb,
    PRIMARY KEY (lane_id, block_month, height, tx_index, message_index)
) PARTITION BY RANGE (block_month);

CREATE INDEX messages_by_type ON messages (lane_id, type_url, height DESC, tx_index DESC);
CREATE INDEX messages_by_contract ON messages (lane_id, contract_address, height DESC, tx_index DESC)
    WHERE contract_address IS NOT NULL;

CREATE TABLE account_activity (
    lane_id bigint NOT NULL,
    block_month date NOT NULL,
    height bigint NOT NULL,
    tx_index integer NOT NULL,
    address text NOT NULL,
    roles text[] NOT NULL,
    block_time timestamptz NOT NULL,
    PRIMARY KEY (lane_id, block_month, height, tx_index, address)
) PARTITION BY RANGE (block_month);

CREATE INDEX account_activity_by_time
    ON account_activity (lane_id, address, block_time DESC, height DESC, tx_index DESC);
CREATE INDEX account_activity_by_height ON account_activity (lane_id, address, height DESC, tx_index DESC);

CREATE TABLE transfers (
    lane_id bigint NOT NULL,
    block_month date NOT NULL,
    height bigint NOT NULL,
    tx_index integer NOT NULL,
    transfer_index integer NOT NULL CHECK (transfer_index >= 0),
    sender text NOT NULL,
    recipient text NOT NULL,
    denom text NOT NULL,
    amount numeric(78,0) NOT NULL CHECK (amount > 0),
    event_index integer NOT NULL CHECK (event_index >= 0),
    PRIMARY KEY (lane_id, block_month, height, tx_index, transfer_index)
) PARTITION BY RANGE (block_month);

CREATE INDEX transfers_by_sender ON transfers (lane_id, sender, height DESC, tx_index DESC);
CREATE INDEX transfers_by_recipient ON transfers (lane_id, recipient, height DESC, tx_index DESC);

CREATE TABLE coverage_ranges (
    lane_id bigint NOT NULL REFERENCES lanes(id),
    start_height bigint NOT NULL CHECK (start_height > 0),
    end_height bigint NOT NULL CHECK (start_height <= end_height),
    PRIMARY KEY (lane_id, start_height)
);

CREATE TABLE live_cursors (
    lane_id bigint PRIMARY KEY REFERENCES lanes(id),
    next_height bigint NOT NULL CHECK (next_height > 0)
);
