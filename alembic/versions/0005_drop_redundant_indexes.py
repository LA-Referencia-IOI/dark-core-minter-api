"""Remove non-unique indexes covered by existing unique constraints."""

from alembic import op

revision = "0005_drop_redundant_indexes"
down_revision = "0004_remove_admin_coordination"
branch_labels = None
depends_on = None


def upgrade():
    # Keep regular writes available on PostgreSQL. IF EXISTS also allows a
    # retry if only the first concurrent drop finished before an interruption.
    if op.get_context().dialect.name == "postgresql":
        with op.get_context().autocommit_block():
            op.execute("DROP INDEX CONCURRENTLY IF EXISTS ix_naan_name")
            op.execute("DROP INDEX CONCURRENTLY IF EXISTS ix_ark_metadata_ark_record_id")
    else:
        op.drop_index("ix_naan_name", table_name="ark_records")
        op.drop_index("ix_ark_metadata_ark_record_id", table_name="ark_metadata")


def downgrade():
    op.create_index("ix_naan_name", "ark_records", ["naan", "name"])
    op.create_index("ix_ark_metadata_ark_record_id", "ark_metadata", ["ark_record_id"])
