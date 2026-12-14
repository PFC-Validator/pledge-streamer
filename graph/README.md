# Archive graph projection

Run [setup.sql](setup.sql) once as the database owner. The worker creates
`readnode_graph` on first use and adds its nullable `resume` column when
upgrading. Give the worker permission to alter that table on upgrade.
Maintenance needs permission to delete records in the same AGE graph.

Each step covers at most 32 heights. Transfers and contract calls have separate
limits of 256 rows and 512 KiB per AGE write. A single row may contain up to
64 KiB of variable text before JSON encoding. An oversized row pauses graph
projection and logs its height, transaction and index. The archive continues
to ingest blocks. Review the row before changing the projection limits.

Large heights can span steps. The worker saves its place in `resume` in the
same transaction as each partial write. Graph consumers requiring complete
heights should check `readnode_graph.delivered` for their incarnation. A
height enters this range only after both projections finish.

Archive maintenance removes expired transfers, transaction vertices and
their relationships, then removes accounts without remaining relationships.
A cleanup failure rolls back partition expiration as well. Maintenance also
trims old checkpoints and restarts overlapping partial work from the retained
range. The worker can replay retained records using their existing identities.

Use a new disposable AGE database with the setup script applied to run
`PLEDGE_TEST_AGE_URL=<dsn> go test -count=1 ./graph`. The integration test
expires all of its fixture data.
