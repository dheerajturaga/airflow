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
Tests for the event wait migration, written against the schema as it stood at that revision.

The tables are declared here instead of taken from ``airflow.models``, and alembic moves the
database to the revision, so later migrations and model changes cannot change what these tests exercise.
"""

from __future__ import annotations

from datetime import UTC, datetime
from importlib import import_module
from uuid import UUID

import pytest
import sqlalchemy as sa
from sqlalchemy.exc import IntegrityError

from airflow import settings
from airflow.utils.db import downgrade, upgradedb
from airflow.utils.sqlalchemy import UtcDateTime

pytestmark = pytest.mark.db_test

_migration = import_module("airflow.migrations.versions.0160_3_5_0_add_event_wait")
REVISION = _migration.revision
PREVIOUS_REVISION = _migration.down_revision
DAG_ID = "migration_0160"
RUN_ID = "run"
SOURCE = "migration_0160"
TI_ID = UUID("0199f3a8-0000-7000-8000-000000000160")
NOW = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
EXPECTED_INDEXES = {
    "idx_event_wait_source_type_resolved_at": ["source", "type", "resolved_at"],
    "idx_event_wait_event_id": ["event_id"],
}
EXPECTED_FOREIGN_KEYS = {
    "event_wait_ti_fkey": ("task_instance", ["ti_id"], ["id"]),
    "event_wait_event_fkey": ("event", ["event_id"], ["id"]),
}

metadata = sa.MetaData()
event = sa.Table(
    "event",
    metadata,
    sa.Column("id", sa.Integer, primary_key=True),
    sa.Column("source", sa.String(250)),
    sa.Column("type", sa.String(250)),
    sa.Column("dedup_key", sa.String(250)),
    sa.Column("keys", sa.JSON),
    sa.Column("payload", sa.JSON),
    sa.Column("received_at", UtcDateTime),
)
event_wait = sa.Table(
    "event_wait",
    metadata,
    sa.Column("ti_id", sa.Uuid, primary_key=True),
    sa.Column("source", sa.String(250)),
    sa.Column("type", sa.String(250)),
    sa.Column("match", sa.JSON),
    sa.Column("match_after", UtcDateTime),
    sa.Column("created_at", UtcDateTime),
    sa.Column("event_id", sa.Integer),
    sa.Column("resolved_at", UtcDateTime),
)
dag_run = sa.Table(
    "dag_run",
    metadata,
    sa.Column("id", sa.Integer, primary_key=True),
    sa.Column("dag_id", sa.String(250)),
    sa.Column("run_id", sa.String(250)),
    sa.Column("run_type", sa.String(50)),
    sa.Column("run_after", UtcDateTime),
)
task_instance = sa.Table(
    "task_instance",
    metadata,
    sa.Column("id", sa.Uuid, primary_key=True),
    sa.Column("dag_id", sa.String(250)),
    sa.Column("task_id", sa.String(250)),
    sa.Column("run_id", sa.String(250)),
    sa.Column("region_index", sa.Integer),
    sa.Column("working_set", sa.Boolean),
    sa.Column("try_number", sa.Integer),
    sa.Column("state", sa.String(20)),
    sa.Column("pool", sa.String(256)),
    sa.Column("pool_slots", sa.Integer),
)


def _delete_parent_rows(engine):
    with engine.begin() as connection:
        connection.execute(task_instance.delete().where(task_instance.c.dag_id == DAG_ID))
        connection.execute(dag_run.delete().where(dag_run.c.dag_id == DAG_ID))
        connection.execute(event.delete().where(event.c.source == SOURCE))


@pytest.fixture
def database_before_revision():
    """Move the database to the revision before the migration for one test, then back to the current head."""
    original_async_conn = settings.SQL_ALCHEMY_CONN_ASYNC
    settings.SQL_ALCHEMY_CONN_ASYNC = ""
    settings.dispose_orm(do_log=False)
    settings.configure_orm(disable_connection_pool=True)
    try:
        _delete_parent_rows(settings.engine)
        downgrade(to_revision=PREVIOUS_REVISION)
        yield settings.engine
    finally:
        try:
            upgradedb()
            _delete_parent_rows(settings.engine)
        finally:
            settings.SQL_ALCHEMY_CONN_ASYNC = original_async_conn
            settings.reconfigure_orm()


def _insert_parent_rows(engine) -> int:
    """Create the task instance and the event that a wait references, and return the event id."""
    with engine.begin() as connection:
        connection.execute(
            dag_run.insert().values(dag_id=DAG_ID, run_id=RUN_ID, run_type="manual", run_after=NOW)
        )
        connection.execute(
            task_instance.insert().values(
                id=TI_ID,
                dag_id=DAG_ID,
                task_id="wait",
                run_id=RUN_ID,
                region_index=-1,
                working_set=True,
                try_number=1,
                state="awaiting_event",
                pool="default_pool",
                pool_slots=1,
            )
        )
        return connection.execute(
            event.insert().values(
                source=SOURCE,
                type="pull_request.labeled",
                dedup_key="delivery-1",
                keys={"pr_number": "42"},
                payload={},
                received_at=NOW,
            )
        ).inserted_primary_key[0]


def _insert_wait(engine, event_id: int | None):
    with engine.begin() as connection:
        connection.execute(
            event_wait.insert().values(
                ti_id=TI_ID,
                source=SOURCE,
                type="pull_request.labeled",
                match={"pr_number": "42"},
                match_after=NOW,
                created_at=NOW,
                event_id=event_id,
                resolved_at=NOW if event_id is not None else None,
            )
        )


def _count_rows(engine, table: sa.Table) -> int:
    with engine.connect() as connection:
        return connection.scalar(sa.select(sa.func.count()).select_from(table))


def test_upgrade_creates_the_table_and_downgrade_drops_only_it(database_before_revision):
    engine = database_before_revision
    assert not sa.inspect(engine).has_table("event_wait")

    upgradedb(to_revision=REVISION)

    inspector = sa.inspect(engine)
    assert inspector.get_pk_constraint("event_wait")["constrained_columns"] == ["ti_id"]
    assert {
        index["name"]: index["column_names"]
        for index in inspector.get_indexes("event_wait")
        if index["name"] in EXPECTED_INDEXES
    } == EXPECTED_INDEXES
    assert {
        key["name"]: (key["referred_table"], key["constrained_columns"], key["referred_columns"])
        for key in inspector.get_foreign_keys("event_wait")
    } == EXPECTED_FOREIGN_KEYS
    _insert_wait(engine, _insert_parent_rows(engine))
    assert _count_rows(engine, event_wait) == 1

    downgrade(to_revision=PREVIOUS_REVISION)

    assert not sa.inspect(engine).has_table("event_wait")
    with engine.connect() as connection:
        assert connection.scalars(
            sa.select(task_instance.c.id).where(task_instance.c.dag_id == DAG_ID)
        ).all() == [TI_ID]
        assert connection.scalars(sa.select(event.c.source).where(event.c.source == SOURCE)).all() == [SOURCE]

    upgradedb(to_revision=REVISION)

    assert _count_rows(engine, event_wait) == 0


def test_task_instance_has_at_most_one_wait(database_before_revision):
    engine = database_before_revision
    upgradedb(to_revision=REVISION)
    event_id = _insert_parent_rows(engine)
    _insert_wait(engine, None)

    with pytest.raises(IntegrityError):
        _insert_wait(engine, event_id)

    assert _count_rows(engine, event_wait) == 1


@pytest.mark.parametrize(
    ("deleted_parent", "expected_waits"),
    [
        pytest.param("task_instance", [], id="task_instance"),
        pytest.param("event", [(TI_ID, None, NOW)], id="event"),
    ],
)
def test_wait_goes_with_its_task_instance_and_outlives_its_event(
    database_before_revision, deleted_parent, expected_waits
):
    engine = database_before_revision
    upgradedb(to_revision=REVISION)
    event_id = _insert_parent_rows(engine)
    _insert_wait(engine, event_id)

    with engine.begin() as connection:
        if deleted_parent == "task_instance":
            connection.execute(task_instance.delete().where(task_instance.c.id == TI_ID))
        else:
            connection.execute(event.delete().where(event.c.id == event_id))

    with engine.connect() as connection:
        waits = connection.execute(
            sa.select(event_wait.c.ti_id, event_wait.c.event_id, event_wait.c.resolved_at)
        ).all()
        events_left = connection.scalar(
            sa.select(sa.func.count()).select_from(event).where(event.c.source == SOURCE)
        )
    assert [tuple(row) for row in waits] == expected_waits
    assert events_left == (1 if deleted_parent == "task_instance" else 0)
