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

from fastapi import Depends
from pydantic import StringConstraints

from airflow.api_fastapi.common.parameters.filter import FilterParam, filter_param_factory
from airflow.api_fastapi.common.parameters.range import RangeFilter, datetime_range_filter_factory
from airflow.events.validation import EVENT_IDENTIFIER_PATTERN
from airflow.models.event import Event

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
