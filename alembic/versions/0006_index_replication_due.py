"""Index the first sort key of the durability queue on PostgreSQL."""

from alembic import op
from sqlalchemy import text

revision = "0006_index_replication_due"
down_revision = "0005_drop_redundant_indexes"
branch_labels = None
depends_on = None

_INDEX_NAME = "ix_ark_replication_due"
_DROP_INDEX = f"DROP INDEX CONCURRENTLY IF EXISTS {_INDEX_NAME}"
_CREATE_INDEX = (
    f"CREATE INDEX CONCURRENTLY {_INDEX_NAME} ON ark_records "
    "((coalesce(next_action_at, updated_at))) WHERE processing_stage = 4"
)


def upgrade():
    context = op.get_context()
    if context.dialect.name != "postgresql":
        return

    with context.autocommit_block():
        if not context.as_sql:
            # A concurrent build can leave an invalid index or finish before
            # Alembic records the revision. Reuse a completed build on retry.
            existing = op.get_bind().execute(text("""
                SELECT indisvalid, indrelid = 'ark_records'::regclass
                    AND NOT indisunique AND indnatts = 1
                    AND pg_get_indexdef(indexrelid, 1, true) = 'COALESCE(next_action_at, updated_at)'
                    AND pg_get_expr(indpred, indrelid) = '(processing_stage = 4)'
                    AS expected
                FROM pg_index
                WHERE indexrelid = to_regclass(:index_name)
            """), {"index_name": _INDEX_NAME}).one_or_none()
            if existing is not None:
                if not existing.expected:
                    raise RuntimeError(f"Unexpected definition for {_INDEX_NAME}")
                if existing.indisvalid:
                    return
                op.execute(_DROP_INDEX)
        op.execute(_CREATE_INDEX)


def downgrade():
    context = op.get_context()
    if context.dialect.name == "postgresql":
        with context.autocommit_block():
            op.execute(_DROP_INDEX)
