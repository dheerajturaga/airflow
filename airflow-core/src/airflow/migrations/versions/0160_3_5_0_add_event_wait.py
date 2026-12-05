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
Add event wait table.

Revision ID: b426bc4c13b5
Revises: 0ce0915eec8e
Create Date: 2026-11-30 12:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from airflow.migrations.db_types import StringID
from airflow.migrations.utils import disable_sqlite_fkeys
from airflow.utils.sqlalchemy import UtcDateTime

revision = "b426bc4c13b5"
down_revision = "0ce0915eec8e"
branch_labels = None
depends_on = None
airflow_version = "3.5.0"


def upgrade():
    """Store what a task instance in state ``awaiting_event`` waits for and the event that resumed it."""
    with disable_sqlite_fkeys(op):
        op.create_table(
            "event_wait",
            sa.Column("ti_id", sa.Uuid(), nullable=False),
            sa.Column("source", StringID(), nullable=False),
            sa.Column("type", StringID(), nullable=False),
            sa.Column("match", sa.JSON(), nullable=False),
            sa.Column("match_after", UtcDateTime(), nullable=False),
            sa.Column("created_at", UtcDateTime(), nullable=False),
            sa.Column("event_id", sa.Integer(), nullable=True),
            sa.Column("resolved_at", UtcDateTime(), nullable=True),
            sa.ForeignKeyConstraint(
                ["ti_id"],
                ["task_instance.id"],
                name=op.f("event_wait_ti_fkey"),
                ondelete="CASCADE",
                onupdate="CASCADE",
            ),
            sa.ForeignKeyConstraint(
                ["event_id"], ["event.id"], name=op.f("event_wait_event_fkey"), ondelete="SET NULL"
            ),
            sa.PrimaryKeyConstraint("ti_id", name=op.f("event_wait_pkey")),
        )
        op.create_index(
            "idx_event_wait_source_type_resolved_at", "event_wait", ["source", "type", "resolved_at"]
        )
        op.create_index("idx_event_wait_event_id", "event_wait", ["event_id"])


def downgrade():
    """
    Drop the event wait table.

    Task instances in state ``awaiting_event`` are left as they are. Airflow versions before 3.5.0
    do not know that state, so such task instances have to finish or be cleared before a downgrade.
    """
    with disable_sqlite_fkeys(op):
        op.drop_table("event_wait")
