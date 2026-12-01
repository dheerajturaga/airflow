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
from typing import TYPE_CHECKING, TypeVar

from airflow.api_fastapi.core_api.datamodels.events import EventResponse, EventSummaryResponse

if TYPE_CHECKING:
    from airflow.models.event import Event

T = TypeVar("T", bound=EventSummaryResponse)


def _serialize_events_as(
    response_model: type[T], events: Iterable[Event], readable_dag_ids: set[str] | None
) -> list[T]:
    readable = readable_dag_ids or set()
    responses = []
    for event in events:
        response = response_model.model_validate(event)
        responses.append(
            response.model_copy(
                update={
                    "triggered_dagruns": [run for run in response.triggered_dagruns if run.dag_id in readable]
                }
            )
        )
    return responses


def serialize_events(events: Iterable[Event], *, readable_dag_ids: set[str] | None) -> list[EventResponse]:
    """
    Serialize events, narrowing the Dag runs each one started to the Dags in ``readable_dag_ids``.

    An event belongs to no Dag, so a caller who may read events sees every event; the runs it started
    are per-Dag data and stay behind the Dag permission. ``None`` is treated as no readable Dag. The
    argument has no default so that a new caller has to decide, rather than return every run by
    omission. The narrowing is applied to the response, never to the ``triggered_dagruns`` relationship,
    so the session does not see a changed collection.
    """
    return _serialize_events_as(EventResponse, events, readable_dag_ids)


def serialize_event_summaries(
    events: Iterable[Event], *, readable_dag_ids: set[str] | None
) -> list[EventSummaryResponse]:
    """
    Serialize events without their payload; the triggered Dag runs are narrowed as in ``serialize_events``.

    The payload of the events is not read, so they can be loaded without it.
    """
    return _serialize_events_as(EventSummaryResponse, events, readable_dag_ids)
