# PostgreSQL operations

## Index migrations 0005 and 0006

Revision `0005_drop_redundant_indexes` removes the non-unique indexes
`ix_naan_name` and `ix_ark_metadata_ark_record_id`. The unique indexes
`uq_naan_name` and `ark_metadata_ark_record_id_key` still cover the same columns
and enforce both constraints. The PostgreSQL upgrade uses concurrent drops so
the regular write path remains available, although the drops can wait for
running transactions. The downgrade recreates the non-unique indexes in a
transaction. Schedule a maintenance window for that rebuild on a live database.

Revision `0006_index_replication_due` adds a partial PostgreSQL index for the
first durability-queue sort key. Its concurrent upgrade can resume after an
interrupted build. See the [Omarchy query plans and WAL measurements](archive/replication-index-omarchy.md).

Verify the applied revision with `python -m alembic current`. On PostgreSQL, check that `ix_ark_replication_due` exists and `pg_index.indisvalid` is true before rolling out workers that depend on the indexed query for throughput. Apply the migrations before starting the new revision. Validate the API and all three worker heartbeats after rollout.
