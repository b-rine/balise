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
        # if_not_exists is what makes downgrade-then-upgrade work: downgrade()
        # below deliberately leaves the tables as hypertables, so re-applying
        # this revision would otherwise fail with "table is already a hypertable".
        op.execute(
            f"SELECT create_hypertable('{table}', by_range('received_at'), "
            "migrate_data => true, if_not_exists => TRUE)"
        )


def downgrade() -> None:
    # Deliberately a no-op, not an oversight. TimescaleDB has no inverse of
    # create_hypertable; undoing it means building a plain table, copying every
    # row, dropping the hypertable and renaming — a data-destructive rewrite with
    # no caller. The two paths that matter both work without it: downgrading past
    # this revision reaches 0001's DROP TABLE (which drops a hypertable and its
    # Timescale metadata cleanly), and downgrading only to 0001 leaves hypertables
    # in place, which upgrade()'s if_not_exists tolerates on the way back up.
    pass
