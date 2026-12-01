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
Tests for the event tables migration, written against the schema as it stood at that revision.

The event tables are declared here instead of taken from ``airflow.models``, and alembic moves the
database to the revision, so later migrations and model changes cannot change what these tests exercise.
"""

from __future__ import annotations

from importlib import import_module

import pytest
import sqlalchemy as sa
from sqlalchemy import delete
from sqlalchemy.exc import IntegrityError

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.models.dag import DagModel
from airflow.models.dagrun import DagRun
from airflow.utils.db import downgrade, upgradedb
from airflow.utils.session import create_session
from airflow.utils.sqlalchemy import UtcDateTime

from tests_common.test_utils.db import clear_db_events

pytestmark = pytest.mark.db_test

_migration = import_module("airflow.migrations.versions.0159_3_5_0_add_event_tables")
REVISION = _migration.revision
PREVIOUS_REVISION = _migration.down_revision
DAG_ID = "migration_0159"
EVENT_TABLES = ("event", "event_subscription", "event_dag_run_queue", "dag_run_event")
# All of the table's indexes besides the one behind its unique constraint. The table has no foreign
# keys, so no backend adds an index of its own.
EVENT_INDEXES = {
    "idx_event_received_at": ["received_at"],
    "idx_event_source_type_received_at": ["source", "type", "received_at"],
}
EXPECTED_INDEXES = {
    "event_subscription": {"idx_event_subscription_dag_id", "idx_event_subscription_source_type"},
    "event_dag_run_queue": {"idx_event_dag_run_queue_event_id"},
    "dag_run_event": {"idx_dag_run_event_dag_run_id", "idx_dag_run_event_event_id"},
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
    sa.Column("occurred_at", UtcDateTime),
    sa.Column("received_at", UtcDateTime),
)
event_subscription = sa.Table(
    "event_subscription",
    metadata,
    sa.Column("id", sa.Integer, primary_key=True),
    sa.Column("dag_id", sa.String(250)),
    sa.Column("task_id", sa.String(250)),
    sa.Column("kind", sa.String(10)),
    sa.Column("source", sa.String(250)),
    sa.Column("type", sa.String(250)),
    sa.Column("match", sa.JSON),
    sa.Column("conf", sa.JSON),
    sa.Column("created_at", UtcDateTime),
)
event_dag_run_queue = sa.Table(
    "event_dag_run_queue",
    metadata,
    sa.Column("target_dag_id", sa.String(250), primary_key=True),
    sa.Column("event_id", sa.Integer, primary_key=True),
    sa.Column("conf", sa.JSON),
    sa.Column("created_at", UtcDateTime),
)
dag_run_event = sa.Table(
    "dag_run_event",
    metadata,
    sa.Column("dag_run_id", sa.Integer, primary_key=True),
    sa.Column("event_id", sa.Integer, primary_key=True),
)
dag = sa.table("dag", sa.column("dag_id", sa.String(250)))
dag_run = sa.table("dag_run", sa.column("id", sa.Integer), sa.column("dag_id", sa.String(250)))


def _delete_parent_rows():
    clear_db_events()
    with create_session() as session:
        session.execute(delete(DagRun).where(DagRun.dag_id == DAG_ID))
        session.execute(delete(DagModel).where(DagModel.dag_id == DAG_ID))


@pytest.fixture
def database_before_revision(testing_dag_bundle):
    """Move the database to the revision before the migration for one test, then back to the current head."""
    original_async_conn = settings.SQL_ALCHEMY_CONN_ASYNC
    settings.SQL_ALCHEMY_CONN_ASYNC = ""
    settings.dispose_orm(do_log=False)
    settings.configure_orm(disable_connection_pool=True)
    try:
        _delete_parent_rows()
        downgrade(to_revision=PREVIOUS_REVISION)
        yield settings.engine
    finally:
        try:
            upgradedb()
            _delete_parent_rows()
        finally:
            settings.SQL_ALCHEMY_CONN_ASYNC = original_async_conn
            settings.reconfigure_orm()


def _insert_parent_rows() -> int:
    """Create the Dag and the Dag run that the event tables reference, and return the run's id."""
    with create_session() as session:
        session.add(DagModel(dag_id=DAG_ID, bundle_name="testing", is_stale=False))
        session.flush()
        run = DagRun(dag_id=DAG_ID, run_id="run", run_type="manual", run_after=timezone.utcnow())
        session.add(run)
        session.flush()
        return run.id


def _insert_event_rows(engine, dag_run_id: int) -> int:
    """Store one event with a subscription, a queue row and a run link for it, and return the event id."""
    with engine.begin() as connection:
        event_id = connection.execute(
            event.insert().values(
                source="github",
                type="pull_request.labeled",
                dedup_key="delivery-1",
                keys={"repo": "apache/airflow"},
                payload={"number": 42},
                received_at=timezone.utcnow(),
            )
        ).inserted_primary_key[0]
        connection.execute(
            event_subscription.insert().values(
                dag_id=DAG_ID,
                kind="schedule",
                source="github",
                type="pull_request.labeled",
                match={"repo": "apache/airflow"},
                conf={},
                created_at=timezone.utcnow(),
            )
        )
        connection.execute(
            event_dag_run_queue.insert().values(
                target_dag_id=DAG_ID, event_id=event_id, conf={"pr": "42"}, created_at=timezone.utcnow()
            )
        )
        connection.execute(dag_run_event.insert().values(dag_run_id=dag_run_id, event_id=event_id))
    return event_id


def _count_rows(engine) -> dict[str, int]:
    with engine.connect() as connection:
        return {
            table.name: connection.scalar(sa.select(sa.func.count()).select_from(table))
            for table in (event, event_subscription, event_dag_run_queue, dag_run_event)
        }


def test_upgrade_creates_the_tables_and_downgrade_drops_only_them(database_before_revision):
    engine = database_before_revision
    assert not any(sa.inspect(engine).has_table(name) for name in EVENT_TABLES)

    upgradedb(to_revision=REVISION)

    inspector = sa.inspect(engine)
    assert all(inspector.has_table(name) for name in EVENT_TABLES)
    assert {
        index["name"]: index["column_names"]
        for index in inspector.get_indexes("event")
        if not index["unique"]
    } == EVENT_INDEXES
    for table_name, expected in EXPECTED_INDEXES.items():
        assert expected <= {index["name"] for index in inspector.get_indexes(table_name)}
    dag_run_id = _insert_parent_rows()
    _insert_event_rows(engine, dag_run_id)
    assert _count_rows(engine) == dict.fromkeys(EVENT_TABLES, 1)

    downgrade(to_revision=PREVIOUS_REVISION)

    inspector = sa.inspect(engine)
    assert not any(inspector.has_table(name) for name in EVENT_TABLES)
    with engine.connect() as connection:
        assert connection.scalars(sa.select(dag.c.dag_id).where(dag.c.dag_id == DAG_ID)).all() == [DAG_ID]
        assert connection.scalars(sa.select(dag_run.c.id).where(dag_run.c.dag_id == DAG_ID)).all() == [
            dag_run_id
        ]

    upgradedb(to_revision=REVISION)

    assert all(sa.inspect(engine).has_table(name) for name in EVENT_TABLES)
    assert _count_rows(engine) == dict.fromkeys(EVENT_TABLES, 0)


def test_same_source_and_dedup_key_is_rejected(database_before_revision):
    engine = database_before_revision
    upgradedb(to_revision=REVISION)
    _insert_event_rows(engine, _insert_parent_rows())

    with pytest.raises(IntegrityError), engine.begin() as connection:
        connection.execute(
            event.insert().values(
                source="github",
                type="other",
                dedup_key="delivery-1",
                keys={},
                payload={},
                received_at=timezone.utcnow(),
            )
        )

    with engine.begin() as connection:
        connection.execute(
            event.insert().values(
                source="gitlab",
                type="other",
                dedup_key="delivery-1",
                keys={},
                payload={},
                received_at=timezone.utcnow(),
            )
        )
    assert _count_rows(engine)["event"] == 2


@pytest.mark.parametrize(
    ("deleted_parent", "expected_counts"),
    [
        pytest.param(
            "event",
            {"event": 0, "event_subscription": 1, "event_dag_run_queue": 0, "dag_run_event": 0},
            id="event",
        ),
        pytest.param(
            "dag",
            {"event": 1, "event_subscription": 0, "event_dag_run_queue": 0, "dag_run_event": 1},
            id="dag",
        ),
        pytest.param(
            "dag_run",
            {"event": 1, "event_subscription": 1, "event_dag_run_queue": 1, "dag_run_event": 0},
            id="dag_run",
        ),
    ],
)
def test_deleting_a_parent_cascades_to_the_rows_that_reference_it(
    database_before_revision, deleted_parent, expected_counts
):
    engine = database_before_revision
    upgradedb(to_revision=REVISION)
    dag_run_id = _insert_parent_rows()
    event_id = _insert_event_rows(engine, dag_run_id)

    with engine.begin() as connection:
        if deleted_parent == "event":
            connection.execute(event.delete().where(event.c.id == event_id))
        elif deleted_parent == "dag":
            connection.execute(dag.delete().where(dag.c.dag_id == DAG_ID))
        else:
            connection.execute(dag_run.delete().where(dag_run.c.id == dag_run_id))

    assert _count_rows(engine) == expected_counts
