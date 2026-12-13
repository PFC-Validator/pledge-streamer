-- Existing blocks are explicitly incomplete until the bounded local replay runs.
ALTER TABLE blocks ADD COLUMN history_indexed boolean NOT NULL DEFAULT false;
ALTER TABLE blocks ADD COLUMN messages_complete boolean NOT NULL DEFAULT true;
CREATE INDEX blocks_pending_history ON blocks (incarnation_id,height) WHERE NOT history_indexed;

CREATE TABLE contract_events (
    incarnation_id bigint NOT NULL,
    block_month date NOT NULL,
    height bigint NOT NULL,
    tx_index integer NOT NULL CHECK (tx_index >= -1),
    event_index integer NOT NULL CHECK (event_index >= 0),
    contract text NOT NULL,
    event_type text NOT NULL,
    attributes jsonb NOT NULL CHECK (jsonb_typeof(attributes) = 'array'),
    PRIMARY KEY (incarnation_id, block_month, height, tx_index, event_index)
) PARTITION BY RANGE (block_month);
CREATE INDEX contract_events_history ON contract_events
    (incarnation_id, contract, height DESC, tx_index DESC, event_index DESC);
CREATE INDEX contract_events_attributes ON contract_events USING gin (attributes jsonb_path_ops);

-- Paths contain zero-based TxBody and MsgExec ordinals. A proposed message in a
-- governance proposal is not an executed action and is intentionally excluded.
CREATE TABLE message_paths (
    incarnation_id bigint NOT NULL,
    block_month date NOT NULL,
    height bigint NOT NULL,
    tx_index integer NOT NULL,
    ordinal integer NOT NULL,
    path integer[] NOT NULL,
    grantees text[] NOT NULL,
    type_url text NOT NULL,
    sender text,
    contract text,
    proposal_id text,
    body text,
    PRIMARY KEY (incarnation_id, block_month, height, tx_index, ordinal)
) PARTITION BY RANGE (block_month);
CREATE INDEX message_paths_proposal ON message_paths
    (incarnation_id,proposal_id,height DESC,tx_index DESC,ordinal DESC) WHERE proposal_id IS NOT NULL;
CREATE INDEX message_paths_type ON message_paths (incarnation_id,type_url,height DESC,tx_index DESC,ordinal DESC);
CREATE INDEX message_paths_sender ON message_paths (incarnation_id,sender,height DESC,tx_index DESC,ordinal DESC) WHERE sender IS NOT NULL;
CREATE INDEX message_paths_contract ON message_paths (incarnation_id,contract,height DESC,tx_index DESC,ordinal DESC) WHERE contract IS NOT NULL;

-- The reader may already have created the durable capture journal. An empty
-- changes array proves a captured height with no writes, unlike a missing row.
CREATE TABLE IF NOT EXISTS readnode_changes (
    incarnation_id bigint REFERENCES incarnations(id),
    height bigint NOT NULL,
    block_hash bytea NOT NULL,
    profile text NOT NULL,
    changes jsonb NOT NULL,
    PRIMARY KEY (incarnation_id,height,profile)
);
CREATE INDEX capture_profile_history ON readnode_changes (incarnation_id, profile, height DESC);
CREATE INDEX capture_keys ON readnode_changes USING gin (changes jsonb_path_ops);

-- A trusted snapshot may seed individual keys. It never counts as a complete
-- change journal for the profile or establishes the absence of any other key.
CREATE TABLE state_baselines (
    incarnation_id bigint NOT NULL,
    block_month date NOT NULL,
    height bigint NOT NULL,
    profile text NOT NULL,
    store text NOT NULL,
    key bytea NOT NULL,
    key_hash bytea GENERATED ALWAYS AS (sha256(key)) STORED,
    value bytea,
    PRIMARY KEY (incarnation_id, block_month, profile, store, key_hash, height)
) PARTITION BY RANGE (block_month);
CREATE INDEX state_baselines_lookup ON state_baselines (incarnation_id, profile, store, key_hash, height DESC);
CREATE INDEX blocks_incomplete_messages ON blocks (incarnation_id,height) WHERE NOT messages_complete;
CREATE INDEX message_paths_grantee ON message_paths USING gin (grantees);
