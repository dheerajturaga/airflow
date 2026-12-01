# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""
Add event tables.

Revision ID: 0ce0915eec8e
Revises: feb8b1e719ee
Create Date: 2026-11-19 12:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.migrations.db_types import StringID
from airflow.migrations.utils import disable_sqlite_fkeys
from airflow.utils.sqlalchemy import UtcDateTime

revision = "0ce0915eec8e"
down_revision = "feb8b1e719ee"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Store events, the subscriptions Dags declare on them, queued events and the runs they started."""
    with disable_sqlite_fkeys(op):
        op.create_table(
            "event",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("source", StringID(), nullable=False),
            sa.Column("type", StringID(), nullable=False),
            sa.Column("dedup_key", StringID(), nullable=False),
            sa.Column("keys", sa.JSON(), nullable=False),
            sa.Column("payload", sa.JSON(), nullable=False),
            sa.Column("occurred_at", UtcDateTime(), nullable=True),
            sa.Column("received_at", UtcDateTime(), nullable=False),
            sa.PrimaryKeyConstraint("id", name=op.f("event_pkey")),
            sa.UniqueConstraint("source", "dedup_key", name=op.f("event_source_dedup_key_uq")),
            sqlite_autoincrement=True,
        )
        op.create_index("idx_event_received_at", "event", ["received_at"])
        op.create_index("idx_event_source_type_received_at", "event", ["source", "type", "received_at"])
        op.create_table(
            "event_subscription",
            sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
            sa.Column("dag_id", StringID(), nullable=False),
            sa.Column("task_id", StringID(), nullable=True),
            sa.Column("kind", sa.String(length=10), nullable=False),
            sa.Column("source", StringID(), nullable=False),
            sa.Column("type", StringID(), nullable=False),
            sa.Column("match", sa.JSON(), nullable=False),
            sa.Column("conf", sa.JSON(), nullable=False),
            sa.Column("created_at", UtcDateTime(), nullable=False),
            sa.ForeignKeyConstraint(
                ["dag_id"], ["dag.dag_id"], name=op.f("event_subscription_dag_id_fkey"), ondelete="CASCADE"
            ),
            sa.PrimaryKeyConstraint("id", name=op.f("event_subscription_pkey")),
        )
        op.create_index("idx_event_subscription_dag_id", "event_subscription", ["dag_id"])
        op.create_index("idx_event_subscription_source_type", "event_subscription", ["source", "type"])
        op.create_table(
            "event_dag_run_queue",
            sa.Column("target_dag_id", StringID(), nullable=False),
            sa.Column("event_id", sa.Integer(), nullable=False),
            sa.Column("conf", sa.JSON(), nullable=True),
            sa.Column("created_at", UtcDateTime(), nullable=False),
            sa.ForeignKeyConstraint(
                ["target_dag_id"], ["dag.dag_id"], name=op.f("edrq_dag_fkey"), ondelete="CASCADE"
            ),
            sa.ForeignKeyConstraint(
                ["event_id"], ["event.id"], name=op.f("edrq_event_fkey"), ondelete="CASCADE"
            ),
            sa.PrimaryKeyConstraint("target_dag_id", "event_id", name=op.f("event_dag_run_queue_pkey")),
        )
        op.create_index("idx_event_dag_run_queue_event_id", "event_dag_run_queue", ["event_id"])
        op.create_table(
            "dag_run_event",
            sa.Column("dag_run_id", sa.Integer(), nullable=False),
            sa.Column("event_id", sa.Integer(), nullable=False),
            sa.ForeignKeyConstraint(
                ["dag_run_id"], ["dag_run.id"], name=op.f("dag_run_event_dag_run_id_fkey"), ondelete="CASCADE"
            ),
            sa.ForeignKeyConstraint(
                ["event_id"], ["event.id"], name=op.f("dag_run_event_event_id_fkey"), ondelete="CASCADE"
            ),
            sa.PrimaryKeyConstraint("dag_run_id", "event_id", name=op.f("dag_run_event_pkey")),
        )
        op.create_index("idx_dag_run_event_dag_run_id", "dag_run_event", ["dag_run_id"])
        op.create_index("idx_dag_run_event_event_id", "dag_run_event", ["event_id"])


def downgrade():
    """
    Drop the event tables.

    The Dag runs that events started are left as they are, because rewriting them would change
    the history of those runs. Airflow versions before 3.5.0 know neither their ``run_type``
    (``event_triggered``) nor their ``triggered_by`` (``EVENT``) and fail to load such a run, so
    these runs have to be deleted before a downgrade.
    """
    with disable_sqlite_fkeys(op):
        op.drop_table("dag_run_event")
        op.drop_table("event_dag_run_queue")
        op.drop_table("event_subscription")
        op.drop_table("event")
