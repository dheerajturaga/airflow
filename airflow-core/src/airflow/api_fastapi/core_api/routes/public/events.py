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
from uuid import uuid4

from fastapi import Depends, HTTPException, Response, status
from sqlalchemy import select
from sqlalchemy.orm import defer, subqueryload

from airflow.api_fastapi.common.db.common import SessionDep, paginated_select
from airflow.api_fastapi.common.parameters import (
    QueryEventDedupKeyFilter,
    QueryEventReceivedAtRangeFilter,
    QueryEventSourceFilter,
    QueryEventTypeFilter,
    QueryLimit,
    QueryOffset,
    SortParam,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.compat import HTTP_422_UNPROCESSABLE_CONTENT
from airflow.api_fastapi.core_api.datamodels.events import (
    CreateEventBody,
    EventResponse,
    EventSubscriptionCollectionResponse,
    EventSubscriptionResponse,
    EventSummaryCollectionResponse,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import (
    AuthManagerDep,
    GetUserDep,
    ReadableDagsFilterDep,
    requires_access_dag,
    requires_access_event,
)
from airflow.api_fastapi.core_api.services.public.events import serialize_event_summaries, serialize_events
from airflow.api_fastapi.logging.decorators import action_logging
from airflow.events.limits import source_rate_limiter
from airflow.events.manager import event_manager
from airflow.events.validation import EventTooLargeError, InvalidEventError
from airflow.models.dag import DagModel
from airflow.models.event import Event, EventSubscriptionModel

events_router = AirflowRouter(tags=["Event"], prefix="/events")
dag_event_subscriptions_router = AirflowRouter(tags=["Event"], prefix="/dags/{dag_id}/eventSubscriptions")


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
        events_select.options(subqueryload(Event.triggered_dagruns), defer(Event.payload, raiseload=True))
    )
    return EventSummaryCollectionResponse(
        events=serialize_event_summaries(events, readable_dag_ids=readable_dags_filter.value),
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
    event = session.scalar(
        select(Event).where(Event.id == event_id).options(subqueryload(Event.triggered_dagruns))
    )
    if event is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, f"The Event with ID: `{event_id}` was not found")
    return serialize_events([event], readable_dag_ids=readable_dags_filter.value)[0]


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
        # Only an event stored earlier can have started runs. Some auth managers check every Dag to
        # tell which ones the caller may read, so that is resolved for a repeated delivery only and
        # never on the ingest path of a new event.
        readable_dag_ids = auth_manager.get_authorized_dag_ids(user=user, method="GET")
    return serialize_events([registration.event], readable_dag_ids=readable_dag_ids)[0]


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
