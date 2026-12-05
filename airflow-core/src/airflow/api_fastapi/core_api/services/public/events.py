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

from collections.abc import Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, TypeVar

from sqlalchemy import select
from sqlalchemy.orm import contains_eager, lazyload, load_only, subqueryload

from airflow.api_fastapi.core_api.datamodels.events import (
    EventResponse,
    EventSummaryResponse,
    EventWaitResponse,
    TaskInstanceEventWaitReference,
)
from airflow.models.dynamic_region import SENTINEL_REGION_ID
from airflow.models.event import Event, EventWait
from airflow.models.task_coordinates import public_map_index_expression
from airflow.models.taskinstance import TaskInstance
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from uuid import UUID

    from sqlalchemy.orm import Session
    from sqlalchemy.orm.strategy_options import _AbstractLoad

    from airflow.models.dagrun import DagRun

T = TypeVar("T", bound=EventSummaryResponse)


@dataclass
class _EventView:
    """Present an event with the per-Dag data the caller may read, without changing ORM state."""

    value: Event
    triggered_dagruns: list[DagRun]
    resolved_waits: list[TaskInstanceEventWaitReference]

    def __getattr__(self, name: str) -> Any:
        return getattr(self.value, name)


def load_event_references() -> tuple[_AbstractLoad, ...]:
    """
    Load what ``serialize_events`` and ``serialize_event_summaries`` read besides the event, in two queries.

    Without it every event costs one query for the runs it started and one for the waits it resolved.
    Of the task instance of a wait only the columns that locate it are loaded, and not its Dag run.
    """
    return (
        subqueryload(Event.triggered_dagruns),
        subqueryload(Event.resolved_waits)
        .joinedload(EventWait.task_instance)
        .options(
            load_only(
                TaskInstance.dag_id,
                TaskInstance.run_id,
                TaskInstance.task_id,
                TaskInstance.region_id,
                TaskInstance.region_index,
                TaskInstance.working_set,
            ),
            lazyload(TaskInstance.dag_run),
        ),
    )


def _get_public_map_indexes(task_instances: Iterable[TaskInstance], *, session: Session) -> dict[UUID, int]:
    """Return the public map index of each task instance; one query for those in a dynamic region."""
    task_instances = list(task_instances)
    map_indexes = {ti.id: ti.region_index for ti in task_instances if ti.region_id == SENTINEL_REGION_ID}
    if regional := [ti.id for ti in task_instances if ti.id not in map_indexes]:
        rows = session.execute(
            select(TaskInstance.id, public_map_index_expression(TaskInstance)).where(
                TaskInstance.id.in_(regional)
            )
        )
        map_indexes.update({ti_id: map_index for ti_id, map_index in rows})
    return map_indexes


def _serialize_events_as(
    response_model: type[T], events: Iterable[Event], readable_dag_ids: set[str] | None, *, session: Session
) -> list[T]:
    events = list(events)
    readable = readable_dag_ids or set()
    # Without a readable Dag nothing is listed, so the relationships are not read: a new event is
    # serialized that way, which keeps their lazy loads off the ingest path.
    triggered = {
        event.id: [run for run in event.triggered_dagruns if run.dag_id in readable] if readable else []
        for event in events
    }
    # An attempt that was retried or cleared keeps its wait, and its successor waits again and is
    # resumed by the same event. Only the current attempt is listed, so a task instance appears once.
    resumed = {
        event.id: [
            (ti, wait.resolved_at)
            for wait in (event.resolved_waits if readable else ())
            if wait.resolved_at is not None
            and (ti := wait.task_instance) is not None
            and ti.working_set
            and ti.dag_id in readable
        ]
        for event in events
    }
    map_indexes = _get_public_map_indexes((ti for tis in resumed.values() for ti, _ in tis), session=session)
    responses = []
    for event in events:
        references = [
            TaskInstanceEventWaitReference(
                dag_id=ti.dag_id,
                run_id=ti.run_id,
                task_id=ti.task_id,
                map_index=map_index,
                region_id=ti.region_id,
                region_index=ti.region_index,
                resolved_at=resolved_at,
            )
            for ti, resolved_at in resumed[event.id]
            # Its task instance was deleted (with its Dag or run) after the event was read.
            if (map_index := map_indexes.get(ti.id)) is not None
        ]
        references.sort(
            key=lambda ref: (
                ref.dag_id,
                ref.run_id,
                ref.task_id,
                ref.map_index,
                ref.region_index,
                str(ref.region_id),
            )
        )
        responses.append(
            response_model.model_validate(
                _EventView(event, triggered_dagruns=triggered[event.id], resolved_waits=references)
            )
        )
    return responses


def serialize_events(
    events: Iterable[Event], *, readable_dag_ids: set[str] | None, session: Session
) -> list[EventResponse]:
    """
    Serialize events, narrowing what each one did in a Dag to the Dags in ``readable_dag_ids``.

    An event belongs to no Dag, so a caller who may read events sees every event; the runs it started
    and the task instances it resumed are per-Dag data and stay behind the Dag permission. ``None`` is
    treated as no readable Dag. The argument has no default so that a new caller has to decide, rather
    than return every run by omission. The narrowing is applied to the response, never to the
    ``triggered_dagruns`` and ``resolved_waits`` relationships, so the session does not see a changed
    collection.

    Load the events with ``load_event_references``, or each one costs two more queries.
    """
    return _serialize_events_as(EventResponse, events, readable_dag_ids, session=session)


def serialize_event_summaries(
    events: Iterable[Event], *, readable_dag_ids: set[str] | None, session: Session
) -> list[EventSummaryResponse]:
    """
    Serialize events without their payload; what they did in a Dag is narrowed as in ``serialize_events``.

    The payload of the events is not read, so they can be loaded without it.
    """
    return _serialize_events_as(EventSummaryResponse, events, readable_dag_ids, session=session)


def load_event_wait_task_instance() -> _AbstractLoad:
    """
    Load the task instance of each wait from the join of the statement, as ``serialize_event_wait`` reads it.

    The statement has to join ``TaskInstance`` itself: the relationship alone also reaches the archived
    attempts, which only a join in the statement hides. Only the columns that locate the task instance
    and tell whether it waits are loaded, and not its Dag run.
    """
    return contains_eager(EventWait.task_instance).options(
        load_only(
            TaskInstance.dag_id,
            TaskInstance.run_id,
            TaskInstance.task_id,
            TaskInstance.region_id,
            TaskInstance.region_index,
            TaskInstance.state,
            TaskInstance.trigger_timeout,
        ),
        lazyload(TaskInstance.dag_run),
    )


def serialize_event_wait(
    wait: EventWait, task_instance: TaskInstance, *, map_index: int
) -> EventWaitResponse:
    """
    Serialize a wait with the coordinates of its task instance; ``map_index`` is the public one.

    A task instance keeps its ``trigger_timeout`` after it left ``awaiting_event``, so the deadline is
    reported only while it waits.
    """
    waiting = task_instance.state == TaskInstanceState.AWAITING_EVENT
    return EventWaitResponse(
        dag_id=task_instance.dag_id,
        dag_run_id=task_instance.run_id,
        task_id=task_instance.task_id,
        map_index=map_index,
        region_id=task_instance.region_id,
        region_index=task_instance.region_index,
        waiting=waiting,
        source=wait.source,
        type=wait.type,
        match=wait.match,
        match_after=wait.match_after,
        created_at=wait.created_at,
        timeout_at=task_instance.trigger_timeout if waiting else None,
        resolved_at=wait.resolved_at,
        event_id=wait.event_id,
    )
