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

from typing import Annotated
from uuid import UUID, uuid4

from fastapi import Depends, HTTPException, Query, Response, status
from sqlalchemy import select
from sqlalchemy.orm import defer, joinedload

from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
from airflow.api_fastapi.common.db.common import SessionDep, paginated_select
from airflow.api_fastapi.common.parameters import (
    QueryEventDedupKeyFilter,
    QueryEventReceivedAtRangeFilter,
    QueryEventSourceFilter,
    QueryEventSubscriptionKindFilter,
    QueryEventTypeFilter,
    QueryEventWaitMapIndexFilter,
    QueryEventWaitResolvedFilter,
    QueryEventWaitSourceFilter,
    QueryEventWaitTaskIdFilter,
    QueryEventWaitTypeFilter,
    QueryEventWaitWaitingFilter,
    QueryLimit,
    QueryOffset,
    SortParam,
    _DagIdTeamsFilter,
    teams_filter_factory,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.compat import HTTP_422_UNPROCESSABLE_CONTENT
from airflow.api_fastapi.core_api.datamodels.events import (
    CreateEventBody,
    EventResponse,
    EventSubscriptionCollectionResponse,
    EventSubscriptionResponse,
    EventSummaryCollectionResponse,
    EventWaitCollectionResponse,
    EventWaitResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import (
    AuthManagerDep,
    GetUserDep,
    ReadableDagsFilterDep,
    ReadableTIFilterDep,
    requires_access_dag,
    requires_access_event,
)
from airflow.api_fastapi.core_api.services.public.events import (
    load_event_references,
    load_event_wait_task_instance,
    serialize_event_summaries,
    serialize_event_wait,
    serialize_events,
)
from airflow.api_fastapi.core_api.services.public.task_coordinates import (
    TaskScopeDep,
    add_public_map_index,
)
from airflow.api_fastapi.logging.decorators import action_logging
from airflow.events.limits import source_rate_limiter
from airflow.events.manager import event_manager
from airflow.events.validation import EventTooLargeError, InvalidEventError
from airflow.models.dag import DagModel
from airflow.models.event import Event, EventSubscriptionModel, EventWait
from airflow.models.taskinstance import TaskInstance as TI

events_router = AirflowRouter(tags=["Event"], prefix="/events")
dag_event_subscriptions_router = AirflowRouter(tags=["Event"], prefix="/dags/{dag_id}/eventSubscriptions")
task_instance_event_wait_router = AirflowRouter(tags=["Event"], prefix="/dags/{dag_id}/dagRuns/{dag_run_id}")


@events_router.get(
    "",
    dependencies=[Depends(requires_access_event(method="GET"))],
)
def get_events(
    limit: QueryLimit,
    offset: QueryOffset,
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                ["id", "source", "type", "received_at", "occurred_at", "dedup_key"],
                Event,
            ).dynamic_depends("-received_at")
        ),
    ],
    source: QueryEventSourceFilter,
    event_type: QueryEventTypeFilter,
    dedup_key: QueryEventDedupKeyFilter,
    received_at_range: QueryEventReceivedAtRangeFilter,
    readable_dags_filter: ReadableDagsFilterDep,
    session: SessionDep,
) -> EventSummaryCollectionResponse:
    """
    Get events, without their payload.

    The payload of an event can be as large as `[events] max_payload_size` allows, so it is returned
    for one event at a time, by `GET /events/{event_id}`.
    """
    events_select, total_entries = paginated_select(
        statement=select(Event),
        filters=[source, event_type, dedup_key, received_at_range],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )
    events = session.scalars(
        events_select.options(*load_event_references(), defer(Event.payload, raiseload=True))
    )
    return EventSummaryCollectionResponse(
        events=serialize_event_summaries(
            events, readable_dag_ids=readable_dags_filter.value, session=session
        ),
        total_entries=total_entries,
    )


@events_router.get(
    "/{event_id}",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[Depends(requires_access_event(method="GET"))],
)
def get_event(
    event_id: int,
    readable_dags_filter: ReadableDagsFilterDep,
    session: SessionDep,
) -> EventResponse:
    """Get an event."""
    event = session.scalar(select(Event).where(Event.id == event_id).options(*load_event_references()))
    if event is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"The Event with ID: `{event_id}` was not found")
    return serialize_events([event], readable_dag_ids=readable_dags_filter.value, session=session)[0]


@events_router.post(
    "",
    status_code=status.HTTP_201_CREATED,
    responses={
        **create_openapi_http_exception_doc(
            [
                status.HTTP_413_CONTENT_TOO_LARGE,
                HTTP_422_UNPROCESSABLE_CONTENT,
                status.HTTP_429_TOO_MANY_REQUESTS,
            ]
        ),
        status.HTTP_200_OK: {
            "model": EventResponse,
            "description": (
                "An event with this `source` and `dedup_key` was already stored; it is returned unchanged."
            ),
        },
    },
    dependencies=[Depends(requires_access_event(method="POST")), Depends(action_logging())],
)
def create_event(
    body: CreateEventBody,
    response: Response,
    session: SessionDep,
    user: GetUserDep,
    auth_manager: AuthManagerDep,
) -> EventResponse:
    """
    Store an event and queue a run for every Dag whose schedule subscribes to it.

    A delivery that is already stored (same `source` and `dedup_key`) is returned with status 200 instead
    of being stored again. The compact JSON encoding of `payload` is bounded by
    `[events] max_payload_size` bytes and that of `keys` by 16384 bytes (413), and the events of one
    `source` by the rate limit `[events] max_events_per_minute_per_source` (429 with a `Retry-After`
    header). `payload` and `keys` must be JSON that every database stores unchanged (422): no NaN,
    Infinity, lone surrogates or NUL characters, at most 100 levels of objects and arrays, integers within
    64 bits and object names of at most 65535 bytes. No object in them, at any depth, may have a member
    whose name is a reserved serialization key (`__classname__`, `__version__`, `__data__`, `__id__`,
    `__cache__`, `__type`, `__source`, `__var`), the rule that also applies to Dag run conf, XCom values
    and Human-in-the-loop input (422). `occurred_at` must lie between 1970-01-01T00:00:01Z and
    2038-01-19T03:14:07Z (422).
    """
    # Checked before the content of the event, which costs more to check the larger the payload is.
    if not source_rate_limiter.try_acquire(body.source):
        raise HTTPException(
            status.HTTP_429_TOO_MANY_REQUESTS,
            f"Source `{body.source}` has sent more events this minute than this API server accepts",
            headers={"Retry-After": str(source_rate_limiter.retry_after_seconds(body.source))},
        )
    try:
        registration = event_manager.register_event(
            source=body.source,
            type=body.type,
            dedup_key=body.dedup_key or uuid4().hex,
            keys=body.keys,
            payload=body.payload,
            occurred_at=body.occurred_at,
            session=session,
        )
    except EventTooLargeError as error:
        raise HTTPException(status.HTTP_413_CONTENT_TOO_LARGE, str(error)) from error
    except InvalidEventError as error:
        raise HTTPException(HTTP_422_UNPROCESSABLE_CONTENT, str(error)) from error
    readable_dag_ids: set[str] | None = None
    if not registration.created:
        response.status_code = status.HTTP_200_OK
        # Only an event stored earlier can have started runs or resumed tasks. Some auth managers
        # check every Dag to tell which ones the caller may read, so that is resolved for a repeated
        # delivery only and never on the ingest path of a new event.
        readable_dag_ids = auth_manager.get_authorized_dag_ids(user=user, method="GET")
    return serialize_events([registration.event], readable_dag_ids=readable_dag_ids, session=session)[0]


@dag_event_subscriptions_router.get(
    "",
    responses=create_openapi_http_exception_doc([status.HTTP_404_NOT_FOUND]),
    dependencies=[
        Depends(requires_access_dag(method="GET")),
        Depends(requires_access_event(method="GET")),
    ],
)
def get_dag_event_subscriptions(
    dag_id: str,
    kind: QueryEventSubscriptionKindFilter,
    limit: QueryLimit,
    offset: QueryOffset,
    session: SessionDep,
) -> EventSubscriptionCollectionResponse:
    """Get the event subscriptions of a Dag, as the Dag processor last stored them."""
    if session.scalar(select(DagModel.dag_id).where(DagModel.dag_id == dag_id)) is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"The Dag with ID: `{dag_id}` was not found")
    subscriptions_select, total_entries = paginated_select(
        statement=select(EventSubscriptionModel)
        .where(EventSubscriptionModel.dag_id == dag_id)
        .order_by(EventSubscriptionModel.id),
        filters=[kind],
        offset=offset,
        limit=limit,
        session=session,
    )
    return EventSubscriptionCollectionResponse(
        event_subscriptions=[
            EventSubscriptionResponse.model_validate(subscription)
            for subscription in session.scalars(subscriptions_select)
        ],
        total_entries=total_entries,
    )


@task_instance_event_wait_router.get(
    "/taskInstances/{task_id}/{map_index}/eventWait",
    responses=create_openapi_http_exception_doc(
        [status.HTTP_400_BAD_REQUEST, status.HTTP_404_NOT_FOUND, status.HTTP_409_CONFLICT]
    ),
    dependencies=[
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE)),
        Depends(requires_access_event(method="GET")),
    ],
)
def get_task_instance_event_wait(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    scope: TaskScopeDep,
    session: SessionDep,
    map_index: int = -1,
) -> EventWaitResponse:
    """
    Get the event a task instance waits for, or last waited for, in the state `awaiting_event`.

    The wait of the current attempt is returned: while the task instance waits, and afterwards with the
    event that resumed it. A task instance that never waited for an event has none (404).
    """
    row = session.execute(
        add_public_map_index(
            select(TI)
            .where(
                TI.dag_id == dag_id,
                TI.run_id == dag_run_id,
                TI.task_id == task_id,
                TI.region_id == scope.region_id,
                TI.region_index == scope.region_index,
            )
            .options(joinedload(TI.event_wait))
        )
    ).one_or_none()
    if row is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"The Task Instance with dag_id: `{dag_id}`, run_id: `{dag_run_id}`, task_id: `{task_id}` "
            f"and map_index: `{map_index}` was not found",
        )
    task_instance, public_map_index = row
    if task_instance.event_wait is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            f"The Task Instance with dag_id: `{dag_id}`, run_id: `{dag_run_id}`, task_id: `{task_id}` "
            f"and map_index: `{map_index}` has not waited for an event",
        )
    return serialize_event_wait(task_instance.event_wait, task_instance, map_index=public_map_index)


@task_instance_event_wait_router.get(
    "/eventWaits",
    responses=create_openapi_http_exception_doc([status.HTTP_400_BAD_REQUEST]),
    dependencies=[
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE)),
        Depends(requires_access_event(method="GET")),
    ],
)
def get_event_waits(
    dag_id: str,
    dag_run_id: str,
    limit: QueryLimit,
    offset: QueryOffset,
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                ["created_at", "resolved_at", "source", "type"],
                EventWait,
                to_replace={"task_id": TI.task_id},
            ).dynamic_depends("created_at")
        ),
    ],
    readable_ti_filter: ReadableTIFilterDep,
    teams: Annotated[_DagIdTeamsFilter, Depends(teams_filter_factory(TI.dag_id))],
    task_id: QueryEventWaitTaskIdFilter,
    map_index: QueryEventWaitMapIndexFilter,
    source: QueryEventWaitSourceFilter,
    event_type: QueryEventWaitTypeFilter,
    resolved: QueryEventWaitResolvedFilter,
    waiting: QueryEventWaitWaitingFilter,
    session: SessionDep,
    region_id: Annotated[UUID | None, Query()] = None,
    region_index: Annotated[int | None, Query(ge=-1)] = None,
) -> EventWaitCollectionResponse:
    """
    Get the event waits of the current attempt of task instances.

    A wait is what a task instance waits for, or last waited for, in the state `awaiting_event`. Use
    `~` as `dag_id` or `dag_run_id` to list the waits of every Dag or of every run. A task instance
    that never waited for an event has no wait, so asking for one by `task_id` and `map_index`
    returns an empty list for it.
    """
    if region_index is not None and region_id is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "region_index requires region_id")
    # The task instance is joined in the statement, which is what hides the archived attempts.
    query = add_public_map_index(
        select(EventWait).join(TI, EventWait.ti_id == TI.id).options(load_event_wait_task_instance())
    )
    if dag_id != "~":
        query = query.where(TI.dag_id == dag_id)
    if dag_run_id != "~":
        query = query.where(TI.run_id == dag_run_id)
    if region_id is not None:
        query = query.where(TI.region_id == region_id)
    if region_index is not None:
        query = query.where(TI.region_index == region_index)
    event_waits_select, total_entries = paginated_select(
        statement=query,
        filters=[readable_ti_filter, teams, task_id, map_index, source, event_type, resolved, waiting],
        order_by=order_by,
        offset=offset,
        limit=limit,
        session=session,
    )
    return EventWaitCollectionResponse(
        event_waits=[
            serialize_event_wait(wait, wait.task_instance, map_index=public_map_index)
            for wait, public_map_index in session.execute(event_waits_select)
        ],
        total_entries=total_entries,
    )
