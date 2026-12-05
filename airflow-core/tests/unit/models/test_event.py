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
from __future__ import annotations

from datetime import UTC, datetime
from uuid import UUID

import pytest
import time_machine
from sqlalchemy import delete, func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import joinedload

from airflow._shared.timezones import timezone
from airflow.models.dag import DagModel
from airflow.models.dagrun import DagRun
from airflow.models.event import (
    Event,
    EventDagRunQueue,
    EventSubscriptionKind,
    EventSubscriptionModel,
    EventWait,
    build_event_consumed_by_dag_clause,
    dag_run_event_association_table,
    insert_event_dag_run_queue_rows,
)
from airflow.models.taskinstance import TaskInstance
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.db import clear_db_dags, clear_db_events, clear_db_runs

pytestmark = pytest.mark.db_test

DAG_ID = "event_consumer"
OTHER_DAG_ID = "other_consumer"
NOW = datetime(2026, 11, 19, 12, 0, tzinfo=UTC)


@pytest.fixture(autouse=True)
def _clean_tables():
    clear_db_events()
    clear_db_runs()
    clear_db_dags()
    yield
    clear_db_events()
    clear_db_runs()
    clear_db_dags()


@pytest.fixture
def dag_model(session, testing_dag_bundle):
    model = DagModel(dag_id=DAG_ID, bundle_name="testing", is_stale=False)
    session.add(model)
    session.flush()
    return model


@pytest.fixture
def event(session):
    row = Event(
        source="github",
        type="pull_request.labeled",
        dedup_key="delivery-1",
        keys={"repo": "apache/airflow", "pr_number": "42"},
        payload={"pull_request": {"number": 42}},
    )
    session.add(row)
    session.flush()
    return row


def _create_run(session, dag_id: str) -> DagRun:
    run = DagRun(
        dag_id=dag_id,
        run_id=f"{dag_id}_run",
        run_type=DagRunType.EVENT_TRIGGERED,
        triggered_by=DagRunTriggeredByType.EVENT,
        run_after=timezone.utcnow(),
        state=DagRunState.QUEUED,
    )
    session.add(run)
    session.flush()
    return run


def _count(session, selectable) -> int:
    return session.scalar(select(func.count()).select_from(selectable))


def _create_wait(session, ti_id, **values) -> EventWait:
    wait = EventWait(
        **{
            "ti_id": ti_id,
            "source": "github",
            "type": "pull_request.labeled",
            "match": {"pr_number": "42"},
            "match_after": NOW,
            **values,
        }
    )
    session.add(wait)
    session.flush()
    return wait


@pytest.fixture
def waiting_ti(session, create_task_instance):
    return create_task_instance(
        dag_id="event_waiter", task_id="wait", state=TaskInstanceState.AWAITING_EVENT, session=session
    )


@pytest.mark.parametrize(
    ("kind", "value"),
    [
        (EventSubscriptionKind.SCHEDULE, "schedule"),
        (EventSubscriptionKind.WAIT, "wait"),
        (EventSubscriptionKind.CANCEL, "cancel"),
    ],
)
def test_event_subscription_kind_is_stored_as_its_value(kind, value):
    assert kind == value
    assert str(kind) == value
    assert EventSubscriptionKind(value) is kind


def test_event_defaults_are_set_by_airflow(session):
    with time_machine.travel(NOW, tick=False):
        row = Event(source="github", type="pull_request.labeled", dedup_key="delivery-1")
        session.add(row)
        session.flush()
    session.expire(row)

    assert (row.keys, row.payload, row.occurred_at, row.received_at) == ({}, {}, None, NOW)


def test_event_is_indexed_by_arrival_time_alone_and_within_a_source_and_type():
    assert {index.name: [column.name for column in index.columns] for index in Event.__table__.indexes} == {
        "idx_event_received_at": ["received_at"],
        "idx_event_source_type_received_at": ["source", "type", "received_at"],
    }


def test_queue_is_indexed_by_event_for_the_cascade_of_a_deleted_event():
    assert {
        index.name: [column.name for column in index.columns] for index in EventDagRunQueue.__table__.indexes
    } == {"idx_event_dag_run_queue_event_id": ["event_id"]}


def test_same_delivery_is_rejected(session, event):
    session.add(Event(source=event.source, type="pull_request.closed", dedup_key=event.dedup_key))

    with pytest.raises(IntegrityError):
        session.flush()
    session.rollback()


@pytest.mark.parametrize(
    ("source", "dedup_key"),
    [
        pytest.param("gitlab", "delivery-1", id="other_source"),
        pytest.param("github", "delivery-2", id="other_dedup_key"),
    ],
)
def test_dedup_key_is_scoped_to_the_source(session, event, source, dedup_key):
    session.add(Event(source=source, type=event.type, dedup_key=dedup_key))
    session.flush()

    assert _count(session, Event) == 2


def test_event_triggered_run_round_trips_its_run_type_and_trigger(session, dag_model):
    run = _create_run(session, DAG_ID)
    session.expire(run)

    assert run.run_type == DagRunType.EVENT_TRIGGERED == "event_triggered"
    assert run.triggered_by is DagRunTriggeredByType.EVENT
    assert DagRunType.from_run_id("event_triggered__2026-11-19T12:00:00+00:00") is DagRunType.EVENT_TRIGGERED


def test_deleting_an_event_cascades_to_its_queue_rows_and_run_links(session, dag_model, event):
    run = _create_run(session, DAG_ID)
    insert_event_dag_run_queue_rows(
        [{"target_dag_id": DAG_ID, "event_id": event.id, "conf": {"pr_number": "42"}}], session=session
    )
    event.triggered_dagruns.append(run)
    session.flush()
    assert _count(session, EventDagRunQueue) == 1
    assert _count(session, dag_run_event_association_table) == 1

    session.execute(delete(Event).where(Event.id == event.id))
    session.flush()

    assert _count(session, EventDagRunQueue) == 0
    assert _count(session, dag_run_event_association_table) == 0
    assert _count(session, DagRun) == 1


def test_deleting_a_run_removes_its_event_links_but_keeps_the_event(session, dag_model, event):
    run = _create_run(session, DAG_ID)
    event.triggered_dagruns.append(run)
    session.flush()

    session.execute(delete(DagRun).where(DagRun.id == run.id))
    session.flush()

    assert _count(session, dag_run_event_association_table) == 0
    assert _count(session, Event) == 1


def test_insert_event_dag_run_queue_rows_ignores_rows_already_queued(session, dag_model, event):
    row = {"target_dag_id": DAG_ID, "event_id": event.id, "conf": {"pr_number": "42"}}
    insert_event_dag_run_queue_rows([row], session=session)
    insert_event_dag_run_queue_rows([{**row, "conf": {"pr_number": "43"}}], session=session)

    queued = session.scalars(select(EventDagRunQueue)).all()
    assert [(q.target_dag_id, q.event_id, q.conf) for q in queued] == [
        (DAG_ID, event.id, {"pr_number": "42"})
    ]
    assert queued[0].event is event
    assert queued[0].dag_model is dag_model
    assert queued[0].created_at is not None


def test_queue_rows_without_conf_are_accepted(session, dag_model, event):
    insert_event_dag_run_queue_rows(
        [{"target_dag_id": DAG_ID, "event_id": event.id, "conf": None}], session=session
    )

    assert session.scalars(select(EventDagRunQueue.conf)).all() == [None]


def test_event_consumed_by_dag_clause_is_true_only_once_a_run_of_that_dag_links_the_event(
    session, dag_model, event
):
    other_event = Event(source="github", type="pull_request.labeled", dedup_key="delivery-2")
    session.add(other_event)
    session.flush()
    insert_event_dag_run_queue_rows(
        [{"target_dag_id": DAG_ID, "event_id": e.id, "conf": None} for e in (event, other_event)],
        session=session,
    )
    other_dag_run = _create_run(session, OTHER_DAG_ID)
    other_dag_run.triggering_events.append(event)
    session.flush()

    assert not session.scalar(select(build_event_consumed_by_dag_clause(DAG_ID, event.id)))

    run = _create_run(session, DAG_ID)
    event.triggered_dagruns.append(run)
    session.flush()

    assert session.scalar(select(build_event_consumed_by_dag_clause(DAG_ID, event.id)))
    assert not session.scalar(select(build_event_consumed_by_dag_clause(DAG_ID, other_event.id)))
    pending = session.scalars(
        select(EventDagRunQueue.event_id).where(
            EventDagRunQueue.target_dag_id == DAG_ID,
            ~build_event_consumed_by_dag_clause(EventDagRunQueue.target_dag_id, EventDagRunQueue.event_id),
        )
    ).all()
    assert pending == [other_event.id]
    assert run.triggering_events == [event]
    assert set(event.triggered_dagruns) == {run, other_dag_run}


@pytest.mark.parametrize("delete_with", ["orm", "sql"])
def test_event_subscriptions_are_removed_with_their_dag(session, dag_model, delete_with):
    dag_model.event_subscriptions.append(
        EventSubscriptionModel(
            kind=EventSubscriptionKind.SCHEDULE.value,
            source="github",
            type="pull_request.labeled",
            match={"repo": "apache/airflow"},
            conf={"pr_number": "pull_request.number"},
        )
    )
    session.flush()
    subscription = session.scalars(select(EventSubscriptionModel)).one()
    assert subscription.dag is dag_model
    assert (subscription.dag_id, subscription.task_id, subscription.kind) == (DAG_ID, None, "schedule")
    assert subscription.created_at is not None

    if delete_with == "orm":
        session.delete(dag_model)
    else:
        session.execute(delete(DagModel).where(DagModel.dag_id == DAG_ID))
    session.flush()

    assert _count(session, EventSubscriptionModel) == 0


def test_replacing_the_subscription_list_deletes_the_orphaned_rows(session, dag_model):
    dag_model.event_subscriptions = [
        EventSubscriptionModel(kind="schedule", source="github", type=f"type_{i}") for i in range(2)
    ]
    session.flush()
    assert _count(session, EventSubscriptionModel) == 2

    dag_model.event_subscriptions = []
    session.flush()

    assert _count(session, EventSubscriptionModel) == 0


def test_deleting_a_dag_cascades_to_its_queue_rows(session, dag_model, event):
    insert_event_dag_run_queue_rows(
        [{"target_dag_id": DAG_ID, "event_id": event.id, "conf": None}], session=session
    )

    session.execute(delete(DagModel).where(DagModel.dag_id == DAG_ID))
    session.flush()

    assert _count(session, EventDagRunQueue) == 0
    assert _count(session, Event) == 1


def test_event_wait_references_its_task_instance_and_event_and_is_indexed_for_the_sweeps():
    table = EventWait.__table__

    assert [column.name for column in table.primary_key.columns] == ["ti_id"]
    assert {
        constraint.name: (constraint.referred_table.name, constraint.ondelete, constraint.onupdate)
        for constraint in table.foreign_key_constraints
    } == {
        "event_wait_ti_fkey": ("task_instance", "CASCADE", "CASCADE"),
        "event_wait_event_fkey": ("event", "SET NULL", None),
    }
    assert {index.name: [column.name for column in index.columns] for index in table.indexes} == {
        "idx_event_wait_source_type_resolved_at": ["source", "type", "resolved_at"],
        "idx_event_wait_event_id": ["event_id"],
    }


def test_event_wait_starts_unresolved_at_the_time_the_task_parked(session, waiting_ti):
    with time_machine.travel(NOW, tick=False):
        wait = EventWait(ti_id=waiting_ti.id, source="github", type="pull_request.labeled", match_after=NOW)
        session.add(wait)
        session.flush()
    session.expire(wait)

    assert (wait.match, wait.created_at, wait.event_id, wait.resolved_at) == ({}, NOW, None, None)


def test_task_instance_has_at_most_one_event_wait(session, waiting_ti):
    _create_wait(session, waiting_ti.id)
    session.expunge_all()

    with pytest.raises(IntegrityError):
        _create_wait(session, waiting_ti.id, type="pull_request.closed")
    session.rollback()


def test_event_wait_needs_an_existing_task_instance(session):
    with pytest.raises(IntegrityError):
        _create_wait(session, UUID("01960000-0000-7000-8000-00000000dead"))
    session.rollback()


@pytest.mark.parametrize("delete_with", ["orm", "sql"])
def test_event_wait_is_removed_with_its_task_instance(session, waiting_ti, event, delete_with):
    _create_wait(session, waiting_ti.id, event_id=event.id, resolved_at=NOW)
    session.expunge_all()

    if delete_with == "orm":
        session.delete(session.get(TaskInstance, waiting_ti.id))
    else:
        session.execute(delete(TaskInstance).where(TaskInstance.id == waiting_ti.id))
    session.flush()

    assert _count(session, EventWait) == 0
    assert _count(session, Event) == 1


@pytest.mark.parametrize("delete_with", ["orm", "sql"])
def test_deleting_an_event_keeps_the_waits_it_resolved(session, waiting_ti, event, delete_with):
    _create_wait(session, waiting_ti.id, event_id=event.id, resolved_at=NOW)
    session.expunge_all()

    if delete_with == "orm":
        session.delete(session.get(Event, event.id))
    else:
        session.execute(delete(Event).where(Event.id == event.id))
    session.flush()

    wait = session.scalars(select(EventWait)).one()
    assert (wait.ti_id, wait.event_id, wait.event, wait.resolved_at) == (waiting_ti.id, None, None, NOW)


def test_event_lists_the_waits_it_resolved(session, waiting_ti, event):
    other_event = Event(source="github", type="pull_request.labeled", dedup_key="delivery-2")
    session.add(other_event)
    session.flush()
    resolved = _create_wait(session, waiting_ti.id, event_id=event.id, resolved_at=NOW)
    session.expire_all()

    assert event.resolved_waits == [resolved]
    assert other_event.resolved_waits == []
    assert resolved.event is event
    assert resolved.task_instance.id == waiting_ti.id


def test_task_instance_and_its_event_wait_reference_each_other(session, waiting_ti):
    wait = _create_wait(session, waiting_ti.id)
    session.expire_all()

    loaded = session.scalars(
        select(TaskInstance)
        .where(TaskInstance.id == waiting_ti.id)
        .options(joinedload(TaskInstance.event_wait))
    ).one()
    assert loaded.event_wait is wait
    assert wait.task_instance is loaded


def test_archived_attempt_keeps_its_event_wait_and_the_next_attempt_starts_without_one(session, waiting_ti):
    _create_wait(session, waiting_ti.id)
    archived_id = waiting_ti.id

    successor = session.get(TaskInstance, archived_id).prepare_db_for_next_try(session)
    session.flush()
    session.expire_all()

    assert successor.id != archived_id
    assert session.scalars(select(EventWait.ti_id)).all() == [archived_id]
    assert (
        session.scalars(
            select(TaskInstance)
            .where(TaskInstance.id == successor.id)
            .options(joinedload(TaskInstance.event_wait))
        )
        .one()
        .event_wait
        is None
    )
