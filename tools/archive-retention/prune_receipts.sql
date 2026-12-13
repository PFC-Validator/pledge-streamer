-- Advance each outbox watermark in the same transaction as the deletion.
-- A receipt spanning two months expires with its final block.
WITH batch AS (
    SELECT receipt_id FROM archive_receipts
    WHERE block_month < (SELECT first_keep_month FROM archive_retention WHERE singleton)
    ORDER BY block_month, incarnation_id, name, version, through_height
    LIMIT $1
), removed AS (
    DELETE FROM archive_receipts r USING batch b
    WHERE r.receipt_id = b.receipt_id
    RETURNING r.incarnation_id, r.name, r.version, r.through_height
), expired AS (
    SELECT incarnation_id, name, version, max(through_height) AS last_height
    FROM removed GROUP BY incarnation_id, name, version
), advanced AS (
    UPDATE archive_aggregators a SET expired_through=greatest(a.expired_through,e.last_height)
    FROM expired e
    WHERE (a.incarnation_id, a.name, a.version) = (e.incarnation_id, e.name, e.version)
)
SELECT count(*) FROM removed
