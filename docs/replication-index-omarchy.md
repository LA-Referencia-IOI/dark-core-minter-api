# Replication queue indexes in Omarchy

The benchmark ran on an isolated PostgreSQL 15.20 instance in Omarchy on
2026-12-06. It used 1,650,000 synthetic ARK records, 450,000 of them awaiting
durability. The instance used 256 MB of shared buffers and 4 MB of work memory.
Autovacuum was disabled during the experiment to isolate the writes under
measurement. The database and Docker network were disposable.

## Remove two redundant indexes

Revision `0005_drop_redundant_indexes` removes the non-unique
`ix_naan_name` and `ix_ark_metadata_ark_record_id` indexes. In the first
paired run, WAL per 10,000 rows fell from 9.460 to 8.606 MB for reservations,
from 10.241 to 9.565 MB for metadata inserts, and from 10.745 to 9.773 MB for
replication metadata updates. The database was 99.3 MiB smaller in the lab.
The replication query returned the same page in the same order and the
median query time was 30.55 ms before and 30.33 ms after.

An independent upgrade, downgrade and re-upgrade verified that the two
unique indexes stayed valid and only the two non-unique indexes changed.

## Add the partial index

Revision `0006_index_replication_due` indexes
`coalesce(next_action_at, updated_at)` for the replication stage
(`processing_stage = 4`). Both variants started from copies of the same
database at revision `0005`. The two variants ran the same SQL captured from
`ARKRepository.get_reconciliation_candidates`.

For 100 results, the median of nine alternating measurements was **29.34 ms
before and 0.39 ms after**, including execution and fetching the result.
Median PostgreSQL execution time in `EXPLAIN ANALYZE` was 34.68 ms before and
0.088 ms after. The initial plan read about 449,650 queue rows and used
temporary files for sorting. The indexed plan used an ordered scan, read
101 queue rows, and recorded zero temporary blocks. The index occupied
9.7 MiB and the concurrent migration generated 9.262 MB of one-time WAL.

Each write measurement is the median of three paired runs of 10,000 rows.
Transactions used batches of 100 rows. Each phase started after a checkpoint
and measured WAL position deltas with full-page writes enabled. The
replication phases included both the queue row and its metadata update.

| Operation | WAL without partial index | WAL with partial index | Change | Median batch latency, before → after |
| --- | ---: | ---: | ---: | ---: |
| Reserve | 8.667 MB | 8.667 MB | <0.01% | 2.68 → 2.73 ms |
| Publish and enter replication | 46.286 MB | 46.974 MB | +1.49% | 3.69 → 3.65 ms |
| Defer replication | 24.658 MB | 25.338 MB | +2.76% | 3.64 → 3.77 ms |
| Complete durability | 25.804 MB | 25.804 MB | <0.01% | 3.59 → 3.64 ms |

The two variants returned identical ordered results in every measured read.
A separate fixture checked pages of 1, 100 and 1,000 ARKs with ties crossing
the page boundary, future retries and missing CIDs. Migration checks also
covered downgrade, reuse of a valid build after repeating the unstamped
revision, and recovery after canceling a concurrent build in PostgreSQL.
The full Minter suite finished with 297 passed, 17 skipped and zero failures.

The batch p95 for completing durability went from 4.64 to 5.01 ms.
These are synthetic lab measurements. They isolate the effect of this index
on PostgreSQL and do not measure end-to-end publishing throughput.

| Raw evidence | SHA-256 |
| --- | --- |
| Redundant-index WAL comparison | `3c8739beeace39ce769997bba7ca63f30fa4feef7f0d7752605f2d0c772cc252` |
| Migration 0005 and initial ordered-scan comparison | `e7495daf146a566b463ef50391c1a5db772c92b49a1d8cf54cb1d6e4e2a9ef7d` |
| Migration 0006, query plans, page checks and WAL comparison | `f6ff63090bbf402e07ff02edad79555662f061787d6b987a82330681dbadc807` |
