"""add read-only balise_ro role for Grafana

Revision ID: 0003
Revises: 0002
Create Date: 2026-08-15
"""
import os

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

_ROLE = "balise_ro"


def upgrade() -> None:
    password = os.environ.get("GRAFANA_DB_PASSWORD", "balise-grafana-ro")
    # CREATE ROLE can't take a bound parameter for PASSWORD (asyncpg's
    # extended protocol rejects it); escape and inline it instead.
    password_literal = password.replace("'", "''")
    op.execute(f"CREATE ROLE {_ROLE} WITH LOGIN PASSWORD '{password_literal}'")
    op.execute(f"GRANT CONNECT ON DATABASE balise TO {_ROLE}")
    op.execute(f"GRANT USAGE ON SCHEMA public TO {_ROLE}")
    op.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA public TO {_ROLE}")
    op.execute(
        f"ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO {_ROLE}"
    )


def downgrade() -> None:
    op.execute(f"ALTER DEFAULT PRIVILEGES IN SCHEMA public REVOKE SELECT ON TABLES FROM {_ROLE}")
    op.execute(f"REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA public FROM {_ROLE}")
    op.execute(f"REVOKE USAGE ON SCHEMA public FROM {_ROLE}")
    op.execute(f"REVOKE CONNECT ON DATABASE balise FROM {_ROLE}")
    op.execute(f"DROP ROLE {_ROLE}")
