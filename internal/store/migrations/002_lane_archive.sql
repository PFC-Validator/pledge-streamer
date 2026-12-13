DO $migration$
BEGIN
    IF (SELECT count(DISTINCT slug) FROM lanes) > 1 THEN
        RAISE EXCEPTION 'shared archive contains multiple lanes; split the data into lane databases before migrating';
    END IF;
END
$migration$;

CREATE TABLE lane_details (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    slug text NOT NULL CHECK (slug <> '')
);

INSERT INTO lane_details (slug)
SELECT DISTINCT slug FROM lanes;

ALTER TABLE lanes RENAME TO incarnations;
ALTER TABLE incarnations RENAME CONSTRAINT lanes_pkey TO incarnations_pkey;
ALTER TABLE incarnations DROP CONSTRAINT lanes_slug_incarnation_key;
ALTER TABLE incarnations DROP COLUMN slug;
ALTER TABLE incarnations ADD UNIQUE (incarnation);
ALTER SEQUENCE lanes_id_seq RENAME TO incarnations_id_seq;

-- Renaming partitioned parent columns also updates their physical partitions
-- and the existing month-local foreign keys without rewriting the rows.
ALTER TABLE blocks RENAME COLUMN lane_id TO incarnation_id;
ALTER TABLE transactions RENAME COLUMN lane_id TO incarnation_id;
ALTER TABLE messages RENAME COLUMN lane_id TO incarnation_id;
ALTER TABLE account_activity RENAME COLUMN lane_id TO incarnation_id;
ALTER TABLE transfers RENAME COLUMN lane_id TO incarnation_id;
ALTER TABLE coverage_ranges RENAME COLUMN lane_id TO incarnation_id;
ALTER TABLE live_cursors RENAME COLUMN lane_id TO incarnation_id;
ALTER INDEX blocks_lane_height_idx RENAME TO blocks_incarnation_height_idx;
ALTER INDEX blocks_lane_time_idx RENAME TO blocks_incarnation_time_idx;
