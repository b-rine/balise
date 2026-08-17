import uuid
from datetime import datetime

import sqlalchemy as sa
from sqlalchemy import ForeignKey, PrimaryKeyConstraint, String
from sqlalchemy.dialects.postgresql import JSONB, UUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class Run(Base):
    __tablename__ = "runs"

    id: Mapped[int] = mapped_column(primary_key=True)
    started_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())
    ended_at: Mapped[datetime | None] = mapped_column(sa.TIMESTAMP(timezone=True), nullable=True)
    platform: Mapped[str] = mapped_column(String, nullable=False)
    source_type: Mapped[str] = mapped_column(String, nullable=False)
    config_json: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    git_commit: Mapped[str | None] = mapped_column(String, nullable=True)
    ground_truth_end_pose_json: Mapped[dict | None] = mapped_column(JSONB, nullable=True)


class IngestBatch(Base):
    """Idempotency ledger: one row per accepted ingest batch.

    An ordinary (non-hypertable) table, so a plain composite
    PRIMARY KEY (run_id, stream, batch_id) works — see BALISE_OVERVIEW.md
    Component 3 for why the stream tables below can't carry this constraint
    themselves once they're hypertables, and why batch_id alone isn't a safe
    conflict target across runs/streams.
    """

    __tablename__ = "ingest_batches"

    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    run_id: Mapped[int] = mapped_column(ForeignKey("runs.id"), nullable=False)
    stream: Mapped[str] = mapped_column(String, nullable=False)
    received_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())

    __table_args__ = (PrimaryKeyConstraint("run_id", "stream", "batch_id"),)


class Blob(Base):
    __tablename__ = "blobs"

    blob_ref: Mapped[str] = mapped_column(sa.Text, primary_key=True)
    size_bytes: Mapped[int] = mapped_column(sa.BigInteger, nullable=False)
    content_type: Mapped[str] = mapped_column(sa.Text, nullable=False)
    uploaded_at: Mapped[datetime] = mapped_column(
        sa.TIMESTAMP(timezone=True), server_default=sa.func.now(), nullable=False
    )


class Pose(Base):
    """`id` + `received_at` form a composite primary key because TimescaleDB
    requires unique/primary-key constraints on a hypertable to include the
    partitioning column. `id` still comes from one sequence per table, so it
    stays globally unique on its own — safe for Étiquette (a separate
    service/database) to use as a stable single-column reference.
    """

    __tablename__ = "poses"

    id: Mapped[int] = mapped_column(sa.BigInteger, sa.Identity(), nullable=False)
    run_id: Mapped[int] = mapped_column(ForeignKey("runs.id"), nullable=False)
    t: Mapped[float] = mapped_column(sa.Float, nullable=False)
    received_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())
    x: Mapped[float] = mapped_column(sa.Float, nullable=False)
    y: Mapped[float] = mapped_column(sa.Float, nullable=False)
    z: Mapped[float] = mapped_column(sa.Float, nullable=False)
    qw: Mapped[float] = mapped_column(sa.Float, nullable=False)
    qx: Mapped[float] = mapped_column(sa.Float, nullable=False)
    qy: Mapped[float] = mapped_column(sa.Float, nullable=False)
    qz: Mapped[float] = mapped_column(sa.Float, nullable=False)
    cov_json: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    seq: Mapped[int] = mapped_column(sa.Integer, nullable=False)

    __table_args__ = (
        PrimaryKeyConstraint("id", "received_at", name="pk_poses"),
        sa.Index("ix_poses_run_id_t", "run_id", "t"),
    )


class ImuSample(Base):
    __tablename__ = "imu_samples"

    id: Mapped[int] = mapped_column(sa.BigInteger, sa.Identity(), nullable=False)
    run_id: Mapped[int] = mapped_column(ForeignKey("runs.id"), nullable=False)
    t: Mapped[float] = mapped_column(sa.Float, nullable=False)
    received_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())
    ax: Mapped[float] = mapped_column(sa.Float, nullable=False)
    ay: Mapped[float] = mapped_column(sa.Float, nullable=False)
    az: Mapped[float] = mapped_column(sa.Float, nullable=False)
    gx: Mapped[float] = mapped_column(sa.Float, nullable=False)
    gy: Mapped[float] = mapped_column(sa.Float, nullable=False)
    gz: Mapped[float] = mapped_column(sa.Float, nullable=False)
    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    seq: Mapped[int] = mapped_column(sa.Integer, nullable=False)

    __table_args__ = (
        PrimaryKeyConstraint("id", "received_at", name="pk_imu_samples"),
        sa.Index("ix_imu_samples_run_id_t", "run_id", "t"),
    )


class FrameMeta(Base):
    __tablename__ = "frame_meta"

    id: Mapped[int] = mapped_column(sa.BigInteger, sa.Identity(), nullable=False)
    run_id: Mapped[int] = mapped_column(ForeignKey("runs.id"), nullable=False)
    t: Mapped[float] = mapped_column(sa.Float, nullable=False)
    received_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())
    frame_path: Mapped[str | None] = mapped_column(String, nullable=True)
    blob_ref: Mapped[str] = mapped_column(String, nullable=False)
    width: Mapped[int] = mapped_column(sa.Integer, nullable=False)
    height: Mapped[int] = mapped_column(sa.Integer, nullable=False)
    exposure_ms: Mapped[float | None] = mapped_column(sa.Float, nullable=True)
    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    seq: Mapped[int] = mapped_column(sa.Integer, nullable=False)

    __table_args__ = (
        PrimaryKeyConstraint("id", "received_at", name="pk_frame_meta"),
        sa.Index("ix_frame_meta_run_id_t", "run_id", "t"),
    )


class TtcEstimate(Base):
    __tablename__ = "ttc_estimates"

    id: Mapped[int] = mapped_column(sa.BigInteger, sa.Identity(), nullable=False)
    run_id: Mapped[int] = mapped_column(ForeignKey("runs.id"), nullable=False)
    t: Mapped[float] = mapped_column(sa.Float, nullable=False)
    received_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())
    object_id: Mapped[str] = mapped_column(String, nullable=False)
    ttc_seconds: Mapped[float] = mapped_column(sa.Float, nullable=False)
    bbox_json: Mapped[dict | None] = mapped_column(JSONB, nullable=True)
    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    seq: Mapped[int] = mapped_column(sa.Integer, nullable=False)

    __table_args__ = (
        PrimaryKeyConstraint("id", "received_at", name="pk_ttc_estimates"),
        sa.Index("ix_ttc_estimates_run_id_t", "run_id", "t"),
    )


class FpgaMetric(Base):
    __tablename__ = "fpga_metrics"

    id: Mapped[int] = mapped_column(sa.BigInteger, sa.Identity(), nullable=False)
    run_id: Mapped[int] = mapped_column(ForeignKey("runs.id"), nullable=False)
    t: Mapped[float] = mapped_column(sa.Float, nullable=False)
    received_at: Mapped[datetime] = mapped_column(sa.TIMESTAMP(timezone=True), server_default=sa.func.now())
    stage: Mapped[str] = mapped_column(String, nullable=False)
    latency_us: Mapped[float] = mapped_column(sa.Float, nullable=False)
    throughput_mbps: Mapped[float] = mapped_column(sa.Float, nullable=False)
    batch_id: Mapped[uuid.UUID] = mapped_column(UUID(as_uuid=True), nullable=False)
    seq: Mapped[int] = mapped_column(sa.Integer, nullable=False)

    __table_args__ = (
        PrimaryKeyConstraint("id", "received_at", name="pk_fpga_metrics"),
        sa.Index("ix_fpga_metrics_run_id_t", "run_id", "t"),
    )
