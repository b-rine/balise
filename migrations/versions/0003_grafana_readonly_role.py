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
    # CREATE ROLE is a DDL/utility statement -- Postgres's extended query
    # protocol (what asyncpg uses under the hood) doesn't accept a bound
    # parameter ($1) in the PASSWORD position; sa.text(...).bindparams(...)
    # produces exactly that and fails with "syntax error at or near $1"
    # (confirmed by actually running this migration during this plan's
    # review). The password must be a literal in the SQL text instead, with
    # embedded single quotes doubled -- the standard SQL-literal escape --
    # since there's no parameterized-statement mechanism available here.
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
