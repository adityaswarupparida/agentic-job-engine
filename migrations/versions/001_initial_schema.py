"""initial schema - 6-table data model

Revision ID: 001
Revises:
Create Date: 2026-04-27
"""

from collections.abc import Sequence

from alembic import op

revision: str = "001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("""
        CREATE TABLE jobs (
            id                UUID PRIMARY KEY,
            user_id           TEXT NOT NULL,
            idempotency_key   TEXT,

            payload           JSONB NOT NULL,

            priority_class    TEXT NOT NULL
                                CHECK (priority_class IN ('high','mid','low')),
            preempt_eligible  BOOLEAN NOT NULL DEFAULT FALSE,
            deadline          TIMESTAMPTZ,

            status            TEXT NOT NULL
                                CHECK (status IN
                                  ('queued','running','paused','succeeded',
                                   'failed','cancelled','dead_letter')),
            scheduled_after   TIMESTAMPTZ NOT NULL DEFAULT now(),

            created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
            finished_at       TIMESTAMPTZ,

            UNIQUE (user_id, idempotency_key)
        )
    """)

    op.execute("""
        CREATE INDEX jobs_dispatch_idx
          ON jobs (scheduled_after, priority_class, created_at)
          WHERE status = 'queued'
    """)

    op.execute("CREATE INDEX jobs_user_idx ON jobs (user_id)")

    op.execute("""
        CREATE TABLE job_leases (
            job_id           UUID PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
            worker_id        TEXT NOT NULL,
            lease_expires_at TIMESTAMPTZ NOT NULL,
            heartbeat_at     TIMESTAMPTZ NOT NULL
        )
    """)

    op.execute("CREATE INDEX job_leases_expiry_idx ON job_leases (lease_expires_at)")

    op.execute("""
        CREATE TABLE job_checkpoints (
            job_id      UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            step        BIGINT NOT NULL,
            blob_ref    TEXT NOT NULL,
            sha256      TEXT NOT NULL,
            created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (job_id, step)
        )
    """)

    op.execute("""
        CREATE TABLE job_attempts (
            id           BIGSERIAL PRIMARY KEY,
            job_id       UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            attempt_num  INT NOT NULL,
            worker_id    TEXT NOT NULL,
            started_at   TIMESTAMPTZ NOT NULL,
            ended_at     TIMESTAMPTZ,
            outcome      TEXT
                          CHECK (outcome IN
                            ('succeeded','failed','lease_expired',
                             'preempted','cancelled')),
            error        TEXT,
            UNIQUE (job_id, attempt_num)
        )
    """)

    op.execute("CREATE INDEX job_attempts_job_idx ON job_attempts (job_id)")

    op.execute("""
        CREATE TABLE job_signals (
            id            BIGSERIAL PRIMARY KEY,
            job_id        UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            signal        TEXT NOT NULL
                            CHECK (signal IN ('pause','cancel','resume')),
            created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
            consumed_at   TIMESTAMPTZ
        )
    """)

    op.execute("""
        CREATE INDEX job_signals_pending_idx
          ON job_signals (job_id)
          WHERE consumed_at IS NULL
    """)

    op.execute("""
        CREATE TABLE job_dependencies (
            parent_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            child_id  UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
            PRIMARY KEY (parent_id, child_id)
        )
    """)

    op.execute("CREATE INDEX job_deps_child_idx  ON job_dependencies (child_id)")
    op.execute("CREATE INDEX job_deps_parent_idx ON job_dependencies (parent_id)")


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS job_dependencies CASCADE")
    op.execute("DROP TABLE IF EXISTS job_signals CASCADE")
    op.execute("DROP TABLE IF EXISTS job_attempts CASCADE")
    op.execute("DROP TABLE IF EXISTS job_checkpoints CASCADE")
    op.execute("DROP TABLE IF EXISTS job_leases CASCADE")
    op.execute("DROP TABLE IF EXISTS jobs CASCADE")
