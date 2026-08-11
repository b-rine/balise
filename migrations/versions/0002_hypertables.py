"""convert stream tables to hypertables, partitioned on received_at

Revision ID: 0002
Revises: 0001
Create Date: 2026-08-10
"""
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None

STREAM_TABLES = ["poses", "imu_samples", "frame_meta", "ttc_estimates", "fpga_metrics"]


def upgrade() -> None:
    op.execute("CREATE EXTENSION IF NOT EXISTS timescaledb")
    for table in STREAM_TABLES:
        # by_range('received_at') is current TimescaleDB syntax (2.13+).
        # On an older TimescaleDB, use the 2-arg form instead:
        #   SELECT create_hypertable('{table}', 'received_at', migrate_data => true)
        op.execute(
            f"SELECT create_hypertable('{table}', by_range('received_at'), migrate_data => true)"
        )


def downgrade() -> None:
    # Nothing to undo here: Alembic always runs this downgrade() before 0001's
    # when downgrading past this revision, and 0001's downgrade() already does
    # DROP TABLE for each stream table. DROP TABLE works fine on a hypertable
    # and also removes its Timescale metadata (chunks, dimensions, etc.), so
    # there's no separate "un-hypertable" step needed.
    pass
