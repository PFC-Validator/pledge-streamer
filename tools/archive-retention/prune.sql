-- Compute the first retained block once per batch in the same statement
-- snapshot as the delete. This keeps concurrent fills safe and avoids
-- searching every retained monthly partition for each expired capture.
-- A retired incarnation may have no remaining blocks.
WITH batch AS (
    SELECT c.incarnation_id, c.height, c.profile
    FROM readnode_changes c
    WHERE c.incarnation_id = $1
      AND c.height < COALESCE((
          SELECT height FROM blocks
          WHERE incarnation_id = $1 ORDER BY height LIMIT 1
      ), 9223372036854775807::bigint)
    ORDER BY c.height, c.profile
    LIMIT $2
)
DELETE FROM readnode_changes c USING batch d
WHERE (c.incarnation_id, c.height, c.profile) = (d.incarnation_id, d.height, d.profile)
