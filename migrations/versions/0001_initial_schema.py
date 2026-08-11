"""initial schema

Revision ID: 0001
Revises:
Create Date: 2026-08-10
"""
import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB, UUID

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def _stream_columns() -> list[sa.Column]:
    """Fresh Column instances every call — SQLAlchemy Column objects can't
    be shared across tables, so this must be re-invoked per create_table."""
    return [
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("run_id", sa.Integer(), sa.ForeignKey("runs.id"), nullable=False),
        sa.Column("t", sa.Float(), nullable=False),
        sa.Column("received_at", sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("batch_id", UUID(as_uuid=True), nullable=False),
        sa.Column("seq", sa.Integer(), nullable=False),
    ]


def upgrade() -> None:
    op.create_table(
        "runs",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("started_at", sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("ended_at", sa.TIMESTAMP(timezone=True), nullable=True),
        sa.Column("platform", sa.String(), nullable=False),
        sa.Column("source_type", sa.String(), nullable=False),
        sa.Column("config_json", JSONB(), nullable=True),
        sa.Column("git_commit", sa.String(), nullable=True),
        sa.Column("ground_truth_end_pose_json", JSONB(), nullable=True),
    )

    op.create_table(
        "ingest_batches",
        sa.Column("batch_id", UUID(as_uuid=True), nullable=False),
        sa.Column("run_id", sa.Integer(), sa.ForeignKey("runs.id"), nullable=False),
        sa.Column("stream", sa.String(), nullable=False),
        sa.Column("received_at", sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.PrimaryKeyConstraint("run_id", "stream", "batch_id"),
    )

    op.create_table(
        "poses",
        *_stream_columns(),
        sa.Column("x", sa.Float(), nullable=False),
        sa.Column("y", sa.Float(), nullable=False),
        sa.Column("z", sa.Float(), nullable=False),
        sa.Column("qw", sa.Float(), nullable=False),
        sa.Column("qx", sa.Float(), nullable=False),
        sa.Column("qy", sa.Float(), nullable=False),
        sa.Column("qz", sa.Float(), nullable=False),
        sa.Column("cov_json", JSONB(), nullable=True),
        sa.PrimaryKeyConstraint("id", "received_at", name="pk_poses"),
    )
    op.create_index("ix_poses_run_id_t", "poses", ["run_id", "t"])

    op.create_table(
        "imu_samples",
        *_stream_columns(),
        sa.Column("ax", sa.Float(), nullable=False),
        sa.Column("ay", sa.Float(), nullable=False),
        sa.Column("az", sa.Float(), nullable=False),
        sa.Column("gx", sa.Float(), nullable=False),
        sa.Column("gy", sa.Float(), nullable=False),
        sa.Column("gz", sa.Float(), nullable=False),
        sa.PrimaryKeyConstraint("id", "received_at", name="pk_imu_samples"),
    )
    op.create_index("ix_imu_samples_run_id_t", "imu_samples", ["run_id", "t"])

    op.create_table(
        "frame_meta",
        *_stream_columns(),
        sa.Column("frame_path", sa.String(), nullable=True),
        sa.Column("blob_ref", sa.String(), nullable=False),
        sa.Column("width", sa.Integer(), nullable=False),
        sa.Column("height", sa.Integer(), nullable=False),
        sa.Column("exposure_ms", sa.Float(), nullable=True),
        sa.PrimaryKeyConstraint("id", "received_at", name="pk_frame_meta"),
    )
    op.create_index("ix_frame_meta_run_id_t", "frame_meta", ["run_id", "t"])

    op.create_table(
        "ttc_estimates",
        *_stream_columns(),
        sa.Column("object_id", sa.String(), nullable=False),
        sa.Column("ttc_seconds", sa.Float(), nullable=False),
        sa.Column("bbox_json", JSONB(), nullable=True),
        sa.PrimaryKeyConstraint("id", "received_at", name="pk_ttc_estimates"),
    )
    op.create_index("ix_ttc_estimates_run_id_t", "ttc_estimates", ["run_id", "t"])

    op.create_table(
        "fpga_metrics",
        *_stream_columns(),
        sa.Column("stage", sa.String(), nullable=False),
        sa.Column("latency_us", sa.Float(), nullable=False),
        sa.Column("throughput_mbps", sa.Float(), nullable=False),
        sa.PrimaryKeyConstraint("id", "received_at", name="pk_fpga_metrics"),
    )
    op.create_index("ix_fpga_metrics_run_id_t", "fpga_metrics", ["run_id", "t"])


def downgrade() -> None:
    for table in ("fpga_metrics", "ttc_estimates", "frame_meta", "imu_samples", "poses", "ingest_batches", "runs"):
        op.drop_table(table)
