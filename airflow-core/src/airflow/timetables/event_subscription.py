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

from typing import TYPE_CHECKING, Any

import attrs

from airflow.exceptions import AirflowTimetableInvalid
from airflow.serialization.decoders import decode_event_subscription
from airflow.serialization.encoders import coerce_to_core_timetable, encode_event_subscription
from airflow.timetables.simple import _TrivialTimetable

if TYPE_CHECKING:
    from collections.abc import Iterable

    from pendulum import DateTime

    from airflow.serialization.definitions.event import SerializedEventSubscription
    from airflow.timetables.base import DagRunInfo, DataInterval, TimeRestriction, Timetable
    from airflow.utils.types import DagRunType


def _coerce_event_subscriptions(
    subscriptions: Iterable[SerializedEventSubscription],
) -> list[SerializedEventSubscription]:
    return list(subscriptions)


@attrs.define(eq=False, repr=False, slots=False)
class EventTriggeredTimetable(_TrivialTimetable):
    """
    Timetable that never schedules anything.

    This should not be directly used anywhere, but only set if a Dag is triggered by events.

    :meta private:
    """

    description = "Triggered by events"
    event_triggered = True

    event_subscriptions: list[SerializedEventSubscription] = attrs.field(
        converter=_coerce_event_subscriptions
    )

    @classmethod
    def deserialize(cls, data: dict[str, Any]) -> Timetable:
        return cls([decode_event_subscription(subscription) for subscription in data["event_subscriptions"]])

    def __eq__(self, other: object) -> bool:
        """
        Compare the type and the subscriptions.

        This is only for testing purposes and should not be relied on otherwise.
        """
        if not isinstance(other := coerce_to_core_timetable(other), type(self)):
            return NotImplemented
        return self.event_subscriptions == other.event_subscriptions

    __hash__ = _TrivialTimetable.__hash__

    @property
    def summary(self) -> str:
        return "Event"

    def serialize(self) -> dict[str, Any]:
        return {
            "event_subscriptions": [
                encode_event_subscription(subscription) for subscription in self.event_subscriptions
            ],
        }

    def validate(self) -> None:
        if not self.event_subscriptions:
            raise AirflowTimetableInvalid("An event schedule requires at least one EventSubscription")
        for subscription in self.event_subscriptions:
            try:
                subscription.validate()
            except ValueError as e:
                raise AirflowTimetableInvalid(str(e)) from e
        if any(subscription.has_from_run() for subscription in self.event_subscriptions):
            raise AirflowTimetableInvalid(
                "FromRun cannot be used in a schedule subscription; there is no run to read conf from"
            )

    def generate_run_id(
        self,
        *,
        run_type: DagRunType,
        data_interval: DataInterval | None,
        run_after: DateTime,
        **extra,
    ) -> str:
        """
        Generate Run ID based on Run Type, run_after and logical Date.

        :param run_type: type of DagRun
        :param data_interval: the data interval
        :param run_after: the date before which the Dag run won't start.
        """
        from airflow.models.dagrun import DagRun

        logical_date = data_interval.start if data_interval is not None else run_after

        return DagRun.generate_run_id(run_type=run_type, logical_date=logical_date, run_after=run_after)

    def next_dagrun_info(
        self,
        *,
        last_automated_data_interval: DataInterval | None,
        restriction: TimeRestriction,
    ) -> DagRunInfo | None:
        return None
