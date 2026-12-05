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

from datetime import datetime

from pydantic import AwareDatetime, Field, JsonValue, field_validator

from airflow._shared.secrets_masker import redact
from airflow.api_fastapi.common.region import OmitsMissingRegion, RegionId, RegionIndex
from airflow.api_fastapi.core_api.base import BaseModel, StrictBaseModel
from airflow.events.validation import EVENT_IDENTIFIER_PATTERN, MAX_EVENT_KEYS_SIZE
from airflow.models.base import ID_LEN
from airflow.models.event import EventSubscriptionKind


class CreateEventBody(StrictBaseModel):
    """Create event request: the producer's record of something that happened outside Airflow."""

    source: str = Field(
        min_length=1,
        max_length=ID_LEN,
        pattern=EVENT_IDENTIFIER_PATTERN,
        description=(
            "The system the event came from, such as `github` or `dbt_cloud`. Printable ASCII characters "
            "without spaces."
        ),
    )
    type: str = Field(
        min_length=1,
        max_length=ID_LEN,
        pattern=EVENT_IDENTIFIER_PATTERN,
        description=(
            "What happened, in the source's own vocabulary, such as `pull_request.labeled`. Printable ASCII "
            "characters without spaces."
        ),
    )
    dedup_key: str | None = Field(
        default=None,
        min_length=1,
        max_length=ID_LEN,
        pattern=EVENT_IDENTIFIER_PATTERN,
        description=(
            "The producer's delivery id, in printable ASCII characters without spaces. Together with "
            "`source` it identifies the delivery: sending it again returns the stored event instead of "
            "storing another one. Omit it to have one generated, so the event is always stored."
        ),
    )
    keys: dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Correlation keys that event subscriptions are matched on, such as "
            '`{"repo": "apache/airflow", "pr_number": "42"}`. Values must be strings. Their compact JSON '
            f"encoding is bounded by {MAX_EVENT_KEYS_SIZE} bytes."
        ),
    )
    payload: dict[str, JsonValue] = Field(
        default_factory=dict,
        description=(
            "Opaque JSON handed to the Dags the event triggers; Airflow never interprets it. Its compact "
            "JSON encoding (UTF-8, no whitespace between tokens) is bounded by `[events] max_payload_size` "
            "bytes."
        ),
    )
    occurred_at: AwareDatetime | None = Field(
        default=None,
        description=(
            "When the source says it happened, from 1970-01-01T00:00:01Z to 2038-01-19T03:14:07Z, the range "
            "every supported database stores. `received_at` is set by Airflow when the event is stored."
        ),
    )


class DagRunEventReference(BaseModel):
    """Dag run serializer for event responses."""

    dag_id: str
    run_id: str
    state: str
    start_date: datetime | None
    end_date: datetime | None
    run_after: datetime
    logical_date: datetime | None


class TaskInstanceEventWaitReference(OmitsMissingRegion, BaseModel):
    """Task instance serializer for event responses: a task instance whose wait an event resolved."""

    dag_id: str
    run_id: str
    task_id: str
    map_index: int
    region_id: RegionId = None
    region_index: RegionIndex = None
    resolved_at: datetime = Field(description="When the event resumed the task instance.")


class EventSummaryResponse(BaseModel):
    """Event serializer for the responses that list the stored events: an event without its payload."""

    id: int
    source: str
    type: str
    dedup_key: str
    keys: dict[str, str]
    occurred_at: datetime | None
    received_at: datetime
    triggered_dagruns: list[DagRunEventReference] = Field(description="The Dag runs this event started.")
    resolved_waits: list[TaskInstanceEventWaitReference] = Field(
        description=(
            "The task instances that waited for an event and were resumed by this one. An earlier attempt "
            "of a task instance that was retried or cleared since is not listed."
        ),
    )


class EventResponse(EventSummaryResponse):
    """Event serializer for responses."""

    payload: dict[str, JsonValue]

    @field_validator("payload", mode="after")
    @classmethod
    def redact_payload(cls, v: dict):
        return redact(v)


class EventSummaryCollectionResponse(BaseModel):
    """Event collection response of the events list, whose events come without their payload."""

    events: list[EventSummaryResponse]
    total_entries: int


class EventCollectionResponse(BaseModel):
    """Event collection response."""

    events: list[EventResponse]
    total_entries: int


class EventSubscriptionResponse(BaseModel):
    """Event subscription serializer for responses."""

    id: int
    dag_id: str
    task_id: str | None = Field(
        description=(
            "The task that waits for the events the subscription matches, for a subscription of the kind "
            "`wait`. `null` for a subscription of the Dag as a whole, which every one of the kind "
            "`schedule` is."
        ),
    )
    kind: EventSubscriptionKind = Field(
        description=(
            "`schedule`: a matching event starts a run of the Dag. `wait`: the task `task_id` waits for a "
            "matching event. `cancel` is reserved and does not occur in this release."
        ),
    )
    source: str
    type: str
    match: dict[str, JsonValue] = Field(
        description=(
            "Correlation key name to the value an event must carry. A subscription of the kind `wait` can "
            'also hold a value of the form `{"__type": "from_run", "key": "..."}`, which stands for the '
            "value of that key in the conf of the Dag run the task waits in."
        ),
    )
    conf: dict[str, str] = Field(
        description=(
            "Run conf name to the dotted path in the event payload it is read from. Empty for the kind "
            "`wait`, which starts no run."
        ),
    )
    created_at: datetime


class EventWaitResponse(OmitsMissingRegion, BaseModel):
    """Event wait serializer for responses: what a task instance waits for, or waited for, in `awaiting_event`."""

    dag_id: str
    dag_run_id: str
    task_id: str
    map_index: int
    region_id: RegionId = None
    region_index: RegionIndex = None
    waiting: bool = Field(description="Whether the task instance is in the state `awaiting_event` now.")
    source: str
    type: str
    match: dict[str, str] = Field(
        description=(
            "Correlation key name to the value an event must carry. Values taken from the conf of the Dag "
            "run are already resolved."
        ),
    )
    match_after: datetime = Field(
        description="Only an event received after this moment can resolve the wait.",
    )
    created_at: datetime = Field(description="When the task instance started to wait.")
    timeout_at: datetime | None = Field(
        description=(
            "When the wait times out. `null` for a wait without a timeout and for a task instance that is "
            "no longer in the state `awaiting_event`."
        ),
    )
    resolved_at: datetime | None = Field(
        description="When an event resumed the task instance. `null` while it waits and after a timeout.",
    )
    event_id: int | None = Field(
        description=(
            "The event that resumed the task instance. `null` while `resolved_at` is `null`, and again once "
            "the event is deleted."
        ),
    )


class EventWaitCollectionResponse(BaseModel):
    """Event wait collection response."""

    event_waits: list[EventWaitResponse]
    total_entries: int


class EventSubscriptionCollectionResponse(BaseModel):
    """Event subscription collection response."""

    event_subscriptions: list[EventSubscriptionResponse]
    total_entries: int
