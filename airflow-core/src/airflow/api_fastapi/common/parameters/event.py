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

from typing import TYPE_CHECKING, Annotated

from fastapi import Depends, Query
from pydantic import StringConstraints
from sqlalchemy import or_

from airflow.api_fastapi.common.parameters.base import BaseParam
from airflow.api_fastapi.common.parameters.filter import FilterOptionEnum, FilterParam, filter_param_factory
from airflow.api_fastapi.common.parameters.range import RangeFilter, datetime_range_filter_factory
from airflow.events.validation import EVENT_IDENTIFIER_PATTERN
from airflow.models.event import Event, EventSubscriptionKind, EventSubscriptionModel, EventWait
from airflow.models.task_coordinates import public_map_index_expression
from airflow.models.taskinstance import TaskInstance
from airflow.typing_compat import Self
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from sqlalchemy.sql import Select

# The rule every stored event satisfies. A value outside it can match nothing, and what the database
# makes of it differs: MySQL fails on a character outside the BMP and ignores trailing spaces,
# PostgreSQL rejects NUL.
_EventIdentifier = Annotated[str, StringConstraints(pattern=EVENT_IDENTIFIER_PATTERN)]

QueryEventSourceFilter = Annotated[
    FilterParam[str | None],
    Depends(
        filter_param_factory(
            Event.source,
            _EventIdentifier | None,
            filter_name="source",
            description="Return only the events of this source.",
        )
    ),
]
QueryEventTypeFilter = Annotated[
    FilterParam[str | None],
    Depends(
        filter_param_factory(
            Event.type,
            _EventIdentifier | None,
            filter_name="type",
            description="Return only the events of this type.",
        )
    ),
]
QueryEventDedupKeyFilter = Annotated[
    FilterParam[str | None],
    Depends(
        filter_param_factory(
            Event.dedup_key,
            _EventIdentifier | None,
            filter_name="dedup_key",
            description="Return only the events with this dedup key; with `source`, that names one delivery.",
        )
    ),
]
QueryEventReceivedAtRangeFilter = Annotated[
    RangeFilter, Depends(datetime_range_filter_factory("received_at", Event))
]
QueryEventSubscriptionKindFilter = Annotated[
    FilterParam[str | None],
    Depends(
        filter_param_factory(
            EventSubscriptionModel.kind,
            EventSubscriptionKind | None,
            filter_name="kind",
            transform_callable=lambda kind: kind.value if kind is not None else None,
            description="Return only the subscriptions of this kind.",
        )
    ),
]


class _EventWaitWaitingFilter(BaseParam[bool | None]):
    """Filter event waits on whether their task instance is in the state ``awaiting_event`` now."""

    def to_orm(self, select: Select) -> Select:
        if self.value is None:
            return select
        if self.value:
            return select.where(TaskInstance.state == TaskInstanceState.AWAITING_EVENT)
        # A task instance without a state holds NULL, which `!=` alone leaves out.
        return select.where(
            or_(TaskInstance.state != TaskInstanceState.AWAITING_EVENT, TaskInstance.state.is_(None))
        )

    @classmethod
    def depends(
        cls,
        waiting: bool | None = Query(
            default=None,
            description=(
                "Return only the waits of task instances that are in the state `awaiting_event` now "
                "(`true`), or only those of task instances that have left it (`false`)."
            ),
        ),
    ) -> Self:
        return cls().set_value(waiting)


QueryEventWaitTaskIdFilter = Annotated[
    FilterParam[str | None],
    Depends(
        filter_param_factory(
            TaskInstance.task_id,
            str | None,
            filter_name="task_id",
            description="Return only the waits of the task instances of this task.",
        )
    ),
]
QueryEventWaitMapIndexFilter = Annotated[
    FilterParam[int | None],
    Depends(
        filter_param_factory(
            public_map_index_expression(TaskInstance),
            int | None,
            filter_name="map_index",
            description="Return only the waits of the task instances with this map index.",
        )
    ),
]
QueryEventWaitSourceFilter = Annotated[
    FilterParam[str | None],
    Depends(
        filter_param_factory(
            EventWait.source,
            _EventIdentifier | None,
            filter_name="source",
            description="Return only the waits for events of this source.",
        )
    ),
]
QueryEventWaitTypeFilter = Annotated[
    FilterParam[str | None],
    Depends(
        filter_param_factory(
            EventWait.type,
            _EventIdentifier | None,
            filter_name="type",
            description="Return only the waits for events of this type.",
        )
    ),
]
QueryEventWaitResolvedFilter = Annotated[
    FilterParam[bool | None],
    Depends(
        filter_param_factory(
            EventWait.resolved_at,
            bool | None,
            FilterOptionEnum.IS_NONE,
            filter_name="resolved",
            transform_callable=lambda value: not value if value is not None else None,
            description=(
                "Return only the waits an event has resolved (`true`), or only those no event has "
                "resolved (`false`): the ones still waiting and the ones that timed out."
            ),
        )
    ),
]
QueryEventWaitWaitingFilter = Annotated[_EventWaitWaitingFilter, Depends(_EventWaitWaitingFilter.depends)]
