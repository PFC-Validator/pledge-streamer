-- Optional projections in the Phoenix archive. Never modify bank coverage.
CREATE SCHEMA IF NOT EXISTS tla_shadow;
CREATE TABLE IF NOT EXISTS tla_shadow.checkpoints(
 incarnation bigint NOT NULL,
 height bigint NOT NULL,
 block_hash text NOT NULL,
 block_time timestamptz NOT NULL,
 observation jsonb NOT NULL,
 PRIMARY KEY(incarnation,height)
);
CREATE TABLE IF NOT EXISTS tla_shadow.pools(
 incarnation bigint NOT NULL,
 height bigint NOT NULL,
 lane text NOT NULL,contract text NOT NULL,asset text NOT NULL,
 total numeric NOT NULL,amp_denom text,compounder_lp numeric NOT NULL,
 unattributed numeric NOT NULL, reserves jsonb,positions jsonb NOT NULL,
 PRIMARY KEY(incarnation,height,lane,asset),
 FOREIGN KEY(incarnation,height) REFERENCES tla_shadow.checkpoints ON DELETE CASCADE
);
ALTER TABLE tla_shadow.pools ADD COLUMN IF NOT EXISTS single_asset jsonb;
CREATE TABLE IF NOT EXISTS tla_shadow.flows(
 incarnation bigint NOT NULL,
 height bigint NOT NULL,tx_index integer NOT NULL,event_index integer NOT NULL,
 observed_at timestamptz NOT NULL,tx_hash bytea NOT NULL,
 registry_height bigint NOT NULL,lane text NOT NULL,contract text NOT NULL,
 kind text NOT NULL,wallet text,asset text,lp numeric,shares numeric,claimed numeric,
 attributes jsonb NOT NULL,
 PRIMARY KEY(incarnation,height,tx_index,event_index)
);
CREATE INDEX IF NOT EXISTS tla_flow_wallet ON tla_shadow.flows(incarnation,wallet,height);
CREATE TABLE IF NOT EXISTS tla_shadow.ranges(
 incarnation bigint NOT NULL,lower_height bigint NOT NULL,upper_height bigint NOT NULL,
 through_height bigint NOT NULL, gap text NOT NULL,
 PRIMARY KEY(incarnation,lower_height),
 CHECK (lower_height<=through_height AND through_height<=upper_height)
);

-- Each report is an immutable parity observation. A new model gets a new version.
CREATE TABLE IF NOT EXISTS tla_shadow.reports(
 incarnation bigint NOT NULL, version integer NOT NULL, height bigint NOT NULL,
 report jsonb NOT NULL,
 PRIMARY KEY(incarnation,version,height),
 FOREIGN KEY(incarnation,height) REFERENCES tla_shadow.checkpoints ON DELETE CASCADE
);
-- Sparse reference observations do not confer event coverage.
CREATE TABLE IF NOT EXISTS tla_shadow.baselines(
 incarnation bigint NOT NULL, height bigint NOT NULL,
 block_time timestamptz NOT NULL, observation jsonb NOT NULL,
 PRIMARY KEY(incarnation,height)
);
CREATE INDEX IF NOT EXISTS tla_baseline_time ON tla_shadow.baselines(incarnation,block_time);
CREATE INDEX IF NOT EXISTS tla_observation_time ON tla_shadow.checkpoints(incarnation,block_time);
CREATE INDEX IF NOT EXISTS tla_callback_window ON tla_shadow.flows(incarnation,observed_at)
 WHERE kind='asset/update_rewards_callback';
